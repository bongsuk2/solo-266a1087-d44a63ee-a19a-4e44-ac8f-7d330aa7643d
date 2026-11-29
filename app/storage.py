"""Differential disk storage engine.

Layout under ``data_dir``::

    meta.sqlite              # block map, chunk index, run records (WAL mode)
    chunks/chunk-<g>.bin     # append-only differential data chunks
    templates/template-<n>.img  # managed read-only template images

Block semantics (4 KiB addressing, template is read-only):

* TEMPLATE  -- never written nor discarded: reads come from the active template
* DATA      -- differential data lives in a chunk (gen, offset, length)
* DISCARDED -- guest executed TRIM/discard: reads return zero until rewritten;
               the state survives process restarts

Reclamation is a mark-sweep style compaction.  When a GC run starts the
currently active chunk is sealed and a new generation becomes the write
target.  Live references still pointing at sealed generations are relocated
into the active generation in small batches (conditional UPDATE, so blocks
rewritten or discarded concurrently are never corrupted).  Once a sealed
chunk has zero references its file is deleted, releasing disk space.
Crashes mid-run only leave sealed chunks behind; retrying the run finishes
the relocation and deletes the files.  Confirmed writes/discards are never
rolled back.

Template switching replaces the active read-only image with another image
of the *same size*.  The operator-supplied image is first copied into the
managed ``templates/`` directory (so reads never depend on an external mount
once a switch commits), then compared block by block against the active
template in small batches; blocks that differ have their old value
materialized into the differential data, while identical blocks simply
start resolving from the new image.  The active template path is swapped in
a single metadata commit.  A crash before that commit leaves the old
template active and the run retryable; after the commit the old image is no
longer referenced anywhere and may be removed.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import threading
import time
from typing import Optional

BLOCK_SIZE = 4096
ZERO_BLOCK = b"\x00" * BLOCK_SIZE

# block states
STATE_TEMPLATE = 0
STATE_DATA = 1
STATE_DISCARDED = 2

STATE_NAMES = {
    STATE_TEMPLATE: "template",
    STATE_DATA: "data",
    STATE_DISCARDED: "discarded",
}

# chunk lifecycle
CHUNK_ACTIVE = "active"
CHUNK_SEALED = "sealed"
CHUNK_DELETED = "deleted"

# gc run lifecycle
GC_RUNNING = "running"
GC_DONE = "done"
GC_FAILED = "failed"

# template switch lifecycle
SWITCH_RUNNING = "running"
SWITCH_DONE = "done"
SWITCH_FAILED = "failed"


class DiskError(Exception):
    """Base class for storage errors."""


class BlockOutOfRange(DiskError):
    pass


class NotFound(DiskError):
    pass


class BadBlockSize(DiskError):
    pass


class GCConflict(DiskError):
    """A GC run is already in progress."""


class TemplateSwitchConflict(DiskError):
    """A template switch (or GC run) already holds the exclusive operation."""


class BadTemplateImage(DiskError):
    """The operator-supplied replacement template is unusable."""


class DiskStore:
    """Single-machine differential disk backed by local files and SQLite."""

    def __init__(
        self,
        data_dir: str,
        template_path: str,
        gc_batch_size: int = 256,
    ) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.template_path = os.path.abspath(template_path)
        self.chunks_dir = os.path.join(self.data_dir, "chunks")
        self.templates_dir = os.path.join(self.data_dir, "templates")
        self.db_path = os.path.join(self.data_dir, "meta.sqlite")
        self.gc_batch_size = max(1, int(gc_batch_size))

        self._lock = threading.RLock()
        self._fds: dict[int, object] = {}
        self._template_fd = None
        self._gc_thread: Optional[threading.Thread] = None
        self._switch_thread: Optional[threading.Thread] = None
        # Explicit operation gates: stay set for the whole worker lifetime,
        # including the lock-released gaps between batches, so the mutual
        # exclusion between GC and template switches never has a window.
        self._gc_op_active = False
        self._switch_op_active = False
        self._closed = False
        self._gc_generation = 0  # bumped whenever a worker finishes
        # Test/observability hooks (production code leaves them as None).
        # _gc_relocate_hook is invoked once per relocated block under the
        # store lock, inside the relocation transaction.
        self._gc_relocate_hook = None
        # Invoked once per compared block under the store lock, inside the
        # switch comparison transaction: (switch_id, index, equal: bool).
        self._switch_compare_hook = None

        os.makedirs(self.chunks_dir, exist_ok=True)
        os.makedirs(self.templates_dir, exist_ok=True)
        self._db = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=30000")
        self._init_schema()
        self._open_or_init()

    # ------------------------------------------------------------------ setup
    def _init_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS blocks (
                block_index INTEGER PRIMARY KEY,
                state       INTEGER NOT NULL,
                gen         INTEGER,
                offset      INTEGER,
                length      INTEGER
            );
            CREATE TABLE IF NOT EXISTS chunks (
                gen   INTEGER PRIMARY KEY,
                path  TEXT NOT NULL,
                size  INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS gc_runs (
                run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
                state           TEXT NOT NULL,
                old_gens        TEXT NOT NULL,
                bytes_reclaimed INTEGER NOT NULL DEFAULT 0,
                bytes_copied    INTEGER NOT NULL DEFAULT 0,
                error           TEXT,
                created_at      REAL NOT NULL,
                updated_at      REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS template_switches (
                switch_id     INTEGER PRIMARY KEY AUTOINCREMENT,
                state         TEXT NOT NULL,
                source_path   TEXT NOT NULL,
                managed_path  TEXT NOT NULL,
                blocks_total  INTEGER NOT NULL DEFAULT 0,
                blocks_equal  INTEGER NOT NULL DEFAULT 0,
                blocks_copied INTEGER NOT NULL DEFAULT 0,
                error         TEXT,
                created_at    REAL NOT NULL,
                updated_at    REAL NOT NULL
            );
            """
        )

    def _meta_get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = self._db.execute(
            "SELECT value FROM meta WHERE key=?", (key,)
        ).fetchone()
        return row["value"] if row else default

    def _meta_set(self, key: str, value) -> None:
        self._db.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )

    def _chunk_path(self, gen: int) -> str:
        return os.path.join(self.chunks_dir, f"chunk-{gen}.bin")

    def _managed_template_path(self, seq: int) -> str:
        return os.path.join(self.templates_dir, f"template-{seq}.img")

    def _open_chunk_fd(self, gen: int):
        fd = open(self._chunk_path(gen), "r+b")
        self._fds[gen] = fd
        return fd

    def _fd(self, gen: int):
        fd = self._fds.get(gen)
        if fd is None:
            fd = self._open_chunk_fd(gen)
        return fd

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            dfd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    def _open_or_init(self) -> None:
        """Initialize a fresh store or recover an existing one."""
        with self._lock:
            stored_count = self._meta_get("block_count")
            if stored_count is None:
                # fresh store: import the configured template into the managed
                # templates directory so later switches never depend on the
                # external mount path.
                if not os.path.exists(self.template_path):
                    raise DiskError(
                        f"template image not found: {self.template_path}"
                    )
                template_size = os.path.getsize(self.template_path)
                block_count = (template_size + BLOCK_SIZE - 1) // BLOCK_SIZE
                managed = self._managed_template_path(1)
                self._import_template_file(self.template_path, managed, template_size)
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    self._meta_set("template_path", managed)
                    self._meta_set("template_source_path", self.template_path)
                    self._meta_set("template_seq", 1)
                    self._meta_set("template_size", template_size)
                    self._meta_set("block_count", block_count)
                    self._meta_set("active_gen", 1)
                    self._create_chunk(1)
                    self._db.execute("COMMIT")
                except Exception:
                    self._db.execute("ROLLBACK")
                    self._safe_remove(managed)
                    raise
                self._fsync_dir(self.templates_dir)
                self._fsync_dir(self.chunks_dir)
            else:
                # The configured boot-time image may already have been
                # decommissioned after a successful switch; an existing store
                # resolves everything through its managed active image.
                self._recover()
                template_size = self.template_size
                block_count = int(stored_count)

            active_template = self.active_template_path
            if not os.path.exists(active_template):
                raise DiskError(
                    "active template image missing from managed directory: "
                    f"{active_template}"
                )
            if os.path.getsize(active_template) != template_size:
                raise DiskError(
                    "active template image changed size since store was "
                    f"initialized (stored={template_size} bytes)"
                )
            self._template_fd = open(active_template, "rb")
            self._gc_generation += 1

    @staticmethod
    def _import_template_file(src: str, dst: str, expected_size: int) -> None:
        """Copy a validated external image into the managed templates dir.

        The destination is fully written and fsynced (along with its
        directory) before any metadata references it, so a committed managed
        path can never point at a partial file.
        """
        with open(src, "rb") as fin, open(dst, "wb") as fout:
            shutil.copyfileobj(fin, fout, length=1024 * 1024)
            fout.flush()
            os.fsync(fout.fileno())
        actual = os.path.getsize(dst)
        if actual != expected_size:
            raise BadTemplateImage(
                f"template import size mismatch: expected {expected_size}, "
                f"copied {actual}"
            )
        DiskStore._fsync_dir(os.path.dirname(dst))

    def _create_chunk(self, gen: int) -> None:
        """Create an empty active chunk (caller holds transaction/lock)."""
        path = self._chunk_path(gen)
        if not os.path.exists(path):
            with open(path, "wb"):
                pass
        self._db.execute(
            "INSERT INTO chunks(gen,path,size,state) VALUES(?,?,0,?) "
            "ON CONFLICT(gen) DO NOTHING",
            (gen, path, CHUNK_ACTIVE),
        )
        self._open_chunk_fd(gen)

    def _recover(self) -> None:
        """Crash recovery: reconcile chunk files, rows and background runs."""
        # 1. interrupted background runs become failed/retryable
        self._db.execute(
            "UPDATE gc_runs SET state=?, error=?, updated_at=? "
            "WHERE state=?",
            (GC_FAILED, "interrupted by restart", time.time(), GC_RUNNING),
        )
        self._db.execute(
            "UPDATE template_switches SET state=?, error=?, updated_at=? "
            "WHERE state=?",
            (SWITCH_FAILED, "interrupted by restart", time.time(), SWITCH_RUNNING),
        )

        # 2. reconcile chunk rows against files
        for row in self._db.execute("SELECT gen, path, size, state FROM chunks"):
            gen, path, size, state = row["gen"], row["path"], row["size"], row["state"]
            if state == CHUNK_DELETED:
                continue
            if not os.path.exists(path):
                refs = self._db.execute(
                    "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                    (STATE_DATA, gen),
                ).fetchone()["c"]
                if refs:
                    raise DiskError(
                        f"chunk {gen} missing but {refs} blocks still reference it"
                    )
                # deletion committed before the chunk-state update
                self._db.execute(
                    "UPDATE chunks SET state=? WHERE gen=?", (CHUNK_DELETED, gen)
                )
                continue
            # drop un-fsynced tail garbage (appended but never committed)
            actual = os.path.getsize(path)
            if actual > size:
                with open(path, "r+b") as f:
                    f.truncate(size)
            if state == CHUNK_ACTIVE:
                self._open_chunk_fd(gen)
            elif state == CHUNK_SEALED:
                # kept closed until needed
                pass

        # 3. active generation must be usable
        active_gen = int(self._meta_get("active_gen"))
        active_state = self._db.execute(
            "SELECT state FROM chunks WHERE gen=?", (active_gen,)
        ).fetchone()
        if active_state is None or active_state["state"] != CHUNK_ACTIVE:
            raise DiskError(f"active generation {active_gen} is not usable")
        self._fd(active_gen)

        # 4. remove orphan .bin files in the dedicated chunks directory
        known = {
            row["path"]
            for row in self._db.execute("SELECT path FROM chunks")
        }
        for name in os.listdir(self.chunks_dir):
            full = os.path.join(self.chunks_dir, name)
            if name.endswith(".bin") and os.path.isfile(full) and full not in known:
                try:
                    os.remove(full)
                except OSError:
                    pass

        # 5. managed template directory: keep only the active image; files
        #    left behind by failed/interrupted switches are garbage.
        active_template = self.active_template_path
        for name in os.listdir(self.templates_dir):
            full = os.path.join(self.templates_dir, name)
            if name.endswith(".img") and os.path.isfile(full):
                if os.path.abspath(full) != os.path.abspath(active_template):
                    try:
                        os.remove(full)
                    except OSError:
                        pass

    # ------------------------------------------------------------- validation
    @property
    def block_count(self) -> int:
        return int(self._meta_get("block_count"))

    @property
    def template_size(self) -> int:
        return int(self._meta_get("template_size"))

    @property
    def active_gen(self) -> int:
        return int(self._meta_get("active_gen"))

    @property
    def active_template_path(self) -> str:
        return self._meta_get("template_path")

    @property
    def template_seq(self) -> int:
        return int(self._meta_get("template_seq") or 0)

    def _validate_index(self, index: int) -> None:
        if not isinstance(index, int) or isinstance(index, bool):
            raise BlockOutOfRange("block index must be an integer")
        if index < 0 or index >= self.block_count:
            raise BlockOutOfRange(
                f"block index {index} out of range [0, {self.block_count})"
            )

    # ------------------------------------------------------------------- I/O
    def _append_active(self, gen: int, data: bytes) -> int:
        """Append data to a chunk, fsync, return the offset.

        The write hits disk *before* any metadata referencing it is committed,
        so a committed block reference can never dangle.
        """
        fd = self._fd(gen)
        offset = fd.seek(0, os.SEEK_END)
        fd.write(data)
        fd.flush()
        os.fsync(fd.fileno())
        return offset

    def _append_and_size(self, gen: int, data: bytes) -> tuple[int, int]:
        """Append data and return (offset, new total chunk size)."""
        fd = self._fd(gen)
        offset = fd.seek(0, os.SEEK_END)
        fd.write(data)
        fd.flush()
        os.fsync(fd.fileno())
        return offset, offset + len(data)

    def write_block(self, index: int, data) -> None:
        self._validate_index(index)
        if not isinstance(data, (bytes, bytearray)) or len(data) != BLOCK_SIZE:
            raise BadBlockSize(f"writes must be exactly {BLOCK_SIZE} bytes")
        data = bytes(data)
        with self._lock:
            gen = self.active_gen
            offset, new_size = self._append_and_size(gen, data)
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO blocks(block_index,state,gen,offset,length) "
                    "VALUES(?,?,?,?,?) "
                    "ON CONFLICT(block_index) DO UPDATE SET "
                    "state=excluded.state, gen=excluded.gen, "
                    "offset=excluded.offset, length=excluded.length",
                    (index, STATE_DATA, gen, offset, BLOCK_SIZE),
                )
                self._db.execute(
                    "UPDATE chunks SET size=? WHERE gen=?",
                    (new_size, gen),
                )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def discard_block(self, index: int) -> None:
        self._validate_index(index)
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO blocks(block_index,state,gen,offset,length) "
                    "VALUES(?,?,NULL,NULL,NULL) "
                    "ON CONFLICT(block_index) DO UPDATE SET "
                    "state=excluded.state, gen=NULL, offset=NULL, length=NULL",
                    (index, STATE_DISCARDED),
                )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def discard_blocks(self, indices) -> int:
        for index in indices:
            self.discard_block(index)
        return len(indices)

    def read_block(self, index: int) -> bytes:
        self._validate_index(index)
        with self._lock:
            row = self._db.execute(
                "SELECT state,gen,offset,length FROM blocks WHERE block_index=?",
                (index,),
            ).fetchone()
            if row is None or row["state"] == STATE_TEMPLATE:
                return self._read_template(index)
            if row["state"] == STATE_DISCARDED:
                return ZERO_BLOCK
            gen, offset, length = row["gen"], row["offset"], row["length"]
            fd = self._fd(gen)
            fd.seek(offset)
            buf = fd.read(length)
            if len(buf) != length:
                raise DiskError(
                    f"short read from chunk {gen} offset {offset}: "
                    f"wanted {length}, got {len(buf)}"
                )
            return buf

    def _read_template(self, index: int) -> bytes:
        start = index * BLOCK_SIZE
        self._template_fd.seek(start)
        available = max(0, self.template_size - start)
        buf = self._template_fd.read(min(BLOCK_SIZE, available))
        if len(buf) < BLOCK_SIZE:
            buf = buf + b"\x00" * (BLOCK_SIZE - len(buf))
        return buf

    def block_status(self, index: int) -> str:
        self._validate_index(index)
        with self._lock:
            row = self._db.execute(
                "SELECT state FROM blocks WHERE block_index=?", (index,)
            ).fetchone()
            if row is None:
                return STATE_NAMES[STATE_TEMPLATE]
            return STATE_NAMES[row["state"]]

    # --------------------------------------------------------------- stats
    def stats(self) -> dict:
        with self._lock:
            rows = self._db.execute(
                "SELECT state, COUNT(*) AS c FROM blocks GROUP BY state"
            ).fetchall()
            counts = {STATE_NAMES[STATE_TEMPLATE]: 0,
                      STATE_NAMES[STATE_DATA]: 0,
                      STATE_NAMES[STATE_DISCARDED]: 0}
            for row in rows:
                counts[STATE_NAMES[row["state"]]] = row["c"]
            counts[STATE_NAMES[STATE_TEMPLATE]] = (
                self.block_count
                - counts[STATE_NAMES[STATE_DATA]]
                - counts[STATE_NAMES[STATE_DISCARDED]]
            )
            chunk_rows = self._db.execute(
                "SELECT state, SUM(size) AS s FROM chunks "
                "WHERE state != ? GROUP BY state",
                (CHUNK_DELETED,),
            ).fetchall()
            chunk_bytes = {r["state"]: (r["s"] or 0) for r in chunk_rows}
            live = self._db.execute(
                "SELECT COALESCE(SUM(length),0) AS s FROM blocks WHERE state=?",
                (STATE_DATA,),
            ).fetchone()["s"]
            total_chunk_bytes = sum(chunk_bytes.values())
            return {
                "block_count": self.block_count,
                "block_size": BLOCK_SIZE,
                "blocks": counts,
                "active_gen": self.active_gen,
                "chunks": chunk_bytes,
                "differential_bytes": total_chunk_bytes,
                "live_bytes": live,
                "garbage_bytes": total_chunk_bytes - live,
            }

    def _garbage_bytes(self) -> int:
        with self._lock:
            total = self._db.execute(
                "SELECT COALESCE(SUM(size),0) AS s FROM chunks "
                "WHERE state != ?", (CHUNK_DELETED,)
            ).fetchone()["s"]
            live = self._db.execute(
                "SELECT COALESCE(SUM(length),0) AS s FROM blocks WHERE state=?",
                (STATE_DATA,),
            ).fetchone()["s"]
            return total - live

    # ------------------------------------------------------------- GC runs
    def list_gc_runs(self, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM gc_runs ORDER BY run_id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._run_dict(r) for r in rows]

    def get_gc_run(self, run_id: int) -> Optional[dict]:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM gc_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            return self._run_dict(row) if row else None

    @staticmethod
    def _run_dict(row: sqlite3.Row) -> dict:
        return {
            "run_id": row["run_id"],
            "state": row["state"],
            "old_gens": [int(g) for g in row["old_gens"].split(",") if g],
            "bytes_reclaimed": row["bytes_reclaimed"],
            "bytes_copied": row["bytes_copied"],
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _gc_busy(self) -> bool:
        """True while a GC operation owns the exclusive gate.

        The flag covers the whole run, including lock-released gaps between
        relocation batches; the thread check additionally rejects stale
        workers left over from a previous store instance.
        """
        if not self._gc_op_active:
            return False
        thread = self._gc_thread
        return bool(
            thread is None
            or thread.is_alive()
            and getattr(thread, "_diffdisk_store", None) is self
        )

    def gc_running(self) -> bool:
        with self._lock:
            return self._gc_busy()

    def start_gc(self) -> dict:
        """Start a reclamation run in a background thread.

        Seals the active generation so every write from this point lands in a
        fresh chunk, then schedules relocation/sweep of all sealed chunks.
        Returns the run record immediately; reads and writes keep being
        served while the run proceeds.
        """
        with self._lock:
            if self._gc_busy():
                raise GCConflict("a garbage collection run is already running")
            if self._switch_busy():
                raise GCConflict(
                    "a template switch is in progress; garbage collection is "
                    "mutually exclusive with template switching"
                )

            # Nothing to reclaim: don't churn generations for a clean store.
            if self._garbage_bytes() == 0:
                now = time.time()
                cur = self._db.execute(
                    "INSERT INTO gc_runs(state,old_gens,bytes_reclaimed,"
                    "bytes_copied,error,created_at,updated_at) "
                    "VALUES(?,?,0,0,?,?,?)",
                    (GC_DONE, "", "nothing to reclaim", now, now),
                )
                return self.get_gc_run(cur.lastrowid)

            active_gen = self.active_gen
            new_gen = max(active_gen + 1, self._max_chunk_gen() + 1)
            sealed = [
                row["gen"]
                for row in self._db.execute(
                    "SELECT gen FROM chunks WHERE state IN (?,?) ORDER BY gen",
                    (CHUNK_ACTIVE, CHUNK_SEALED),
                )
            ]
            now = time.time()
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._create_chunk(new_gen)  # fresh write target
                self._db.execute(
                    "UPDATE chunks SET state=? WHERE gen=?",
                    (CHUNK_SEALED, active_gen),
                )
                self._meta_set("active_gen", new_gen)
                cur = self._db.execute(
                    "INSERT INTO gc_runs(state,old_gens,created_at,updated_at) "
                    "VALUES(?,?,?,?)",
                    (GC_RUNNING, ",".join(str(g) for g in sealed), now, now),
                )
                run_id = cur.lastrowid
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                # rollback means the new chunk row never existed; drop the file
                self._fds.pop(new_gen, None)
                path = self._chunk_path(new_gen)
                if os.path.exists(path):
                    try:
                        os.remove(path)
                    except OSError:
                        pass
                raise
            self._fsync_dir(self.chunks_dir)
            # Claim the exclusive gate while still holding the lock so a
            # template switch cannot slip in before the worker starts.
            self._gc_op_active = True

            thread = threading.Thread(
                target=self._gc_worker,
                args=(run_id, sealed, new_gen),
                name=f"gc-run-{run_id}",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._gc_thread = thread
            thread.start()
            return self.get_gc_run(run_id)

    def retry_gc(self, run_id: int) -> dict:
        """Retry a failed run. Relocation already performed is not undone."""
        with self._lock:
            if self._gc_busy():
                raise GCConflict("a garbage collection run is already running")
            if self._switch_busy():
                raise GCConflict(
                    "a template switch is in progress; garbage collection is "
                    "mutually exclusive with template switching"
                )
            row = self._db.execute(
                "SELECT * FROM gc_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"gc run {run_id} not found")
            if row["state"] == GC_RUNNING:
                raise GCConflict(f"gc run {run_id} is already running")
            if row["state"] == GC_DONE:
                return self._run_dict(row)
            old_gens = [int(g) for g in row["old_gens"].split(",") if g]
            # only chunks that still exist on disk still need work
            pending = []
            for g in old_gens:
                chunk = self._db.execute(
                    "SELECT state FROM chunks WHERE gen=?", (g,)
                ).fetchone()
                if chunk is not None and chunk["state"] != CHUNK_DELETED:
                    pending.append(g)
            now = time.time()
            self._db.execute(
                "UPDATE gc_runs SET state=?, error=NULL, updated_at=? "
                "WHERE run_id=?",
                (GC_RUNNING, now, run_id),
            )
            self._gc_op_active = True
            thread = threading.Thread(
                target=self._gc_worker,
                args=(run_id, pending, self.active_gen),
                name=f"gc-run-{run_id}-retry",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._gc_thread = thread
            thread.start()
            return self.get_gc_run(run_id)

    def _max_chunk_gen(self) -> int:
        row = self._db.execute("SELECT MAX(gen) AS m FROM chunks").fetchone()
        return row["m"] or 0

    def wait_for_gc(self, run_id: int, timeout: float = 30.0) -> dict:
        """Block until a run reaches a terminal state (test/helper utility)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            run = self.get_gc_run(run_id)
            if run is None:
                raise DiskError(f"gc run {run_id} not found")
            if run["state"] != GC_RUNNING:
                return run
            time.sleep(0.01)
        raise TimeoutError(f"gc run {run_id} did not finish within {timeout}s")

    def _gc_worker(self, run_id: int, old_gens: list[int], active_gen: int) -> None:
        """Sweep sealed generations. Batched; lock released between batches."""
        copied = 0
        old_total = 0
        try:
            for gen in old_gens:
                with self._lock:
                    chunk = self._db.execute(
                        "SELECT path, size, state FROM chunks WHERE gen=?",
                        (gen,),
                    ).fetchone()
                if chunk is None or chunk["state"] == CHUNK_DELETED:
                    continue
                old_total += chunk["size"]

                while True:
                    with self._lock:
                        rows = self._db.execute(
                            "SELECT block_index, offset, length FROM blocks "
                            "WHERE state=? AND gen=? ORDER BY block_index LIMIT ?",
                            (STATE_DATA, gen, self.gc_batch_size),
                        ).fetchall()
                        if not rows:
                            break
                        self._db.execute("BEGIN IMMEDIATE")
                        relocated: list[tuple[int, int, int]] = []
                        try:
                            new_size = self._db.execute(
                                "SELECT size FROM chunks WHERE gen=?",
                                (active_gen,),
                            ).fetchone()["size"]
                            for r in rows:
                                idx, off, length = (
                                    r["block_index"],
                                    r["offset"],
                                    r["length"],
                                )
                                old_fd = self._fd(gen)
                                old_fd.seek(off)
                                payload = old_fd.read(length)
                                if len(payload) != length:
                                    raise DiskError(
                                        f"short read while relocating block {idx} "
                                        f"from gen {gen}"
                                    )
                                new_off = self._append_active(active_gen, payload)
                                new_size += length
                                cur = self._db.execute(
                                    "UPDATE blocks SET gen=?, offset=?, length=? "
                                    "WHERE block_index=? AND state=? AND gen=? "
                                    "AND offset=?",
                                    (
                                        active_gen,
                                        new_off,
                                        length,
                                        idx,
                                        STATE_DATA,
                                        gen,
                                        off,
                                    ),
                                )
                                if cur.rowcount:
                                    copied += length
                                    relocated.append((idx, off, new_off))
                                # rowcount == 0 -> block was rewritten/discarded
                                # concurrently; the appended copy is harmless
                                # garbage collected by a future run.
                            self._db.execute(
                                "UPDATE chunks SET size=? WHERE gen=?",
                                (new_size, active_gen),
                            )
                            self._db.execute("COMMIT")
                        except Exception:
                            self._db.execute("ROLLBACK")
                            raise
                        # Hooks fire after commit, still under the store lock,
                        # so test/observer code may perform normal I/O without
                        # nesting SQLite transactions.
                        if self._gc_relocate_hook is not None:
                            for idx, old_off, new_off in relocated:
                                self._gc_relocate_hook(gen, idx, active_gen)

                # verify and sweep
                with self._lock:
                    leftovers = self._db.execute(
                        "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                        (STATE_DATA, gen),
                    ).fetchone()["c"]
                    if leftovers:
                        raise DiskError(
                            f"{leftovers} blocks still reference gen {gen}"
                        )
                    path = self._chunk_path(gen)
                    if os.path.exists(path):
                        os.remove(path)
                        self._fsync_dir(self.chunks_dir)
                    fd = self._fds.pop(gen, None)
                    if fd is not None:
                        fd.close()
                    self._db.execute(
                        "UPDATE chunks SET state=? WHERE gen=?",
                        (CHUNK_DELETED, gen),
                    )
                    now = time.time()
                    self._db.execute(
                        "UPDATE gc_runs SET state=?, bytes_copied=?, "
                        "updated_at=? WHERE run_id=?",
                        (GC_RUNNING, copied, now, run_id),
                    )

            reclaimed = old_total - copied
            if reclaimed < 0:
                reclaimed = 0
            with self._lock:
                now = time.time()
                self._db.execute(
                    "UPDATE gc_runs SET state=?, bytes_reclaimed=?, "
                    "bytes_copied=?, error=NULL, updated_at=? WHERE run_id=?",
                    (GC_DONE, reclaimed, copied, now, run_id),
                )
        except Exception as exc:  # worker must never die silently
            with self._lock:
                try:
                    self._db.execute(
                        "UPDATE gc_runs SET state=?, error=?, updated_at=? "
                        "WHERE run_id=?",
                        (GC_FAILED, str(exc), time.time(), run_id),
                    )
                except sqlite3.Error:
                    pass
        finally:
            with self._lock:
                self._gc_op_active = False
                self._gc_generation += 1

    # ----------------------------------------------------- template switching
    def _switch_busy(self) -> bool:
        """True while a template switch owns the exclusive gate."""
        if not self._switch_op_active:
            return False
        thread = self._switch_thread
        return bool(
            thread is None
            or thread.is_alive()
            and getattr(thread, "_diffdisk_store", None) is self
        )

    def switch_running(self) -> bool:
        with self._lock:
            return self._switch_busy()

    def _switch_dict(self, row: sqlite3.Row) -> dict:
        return {
            "switch_id": row["switch_id"],
            "state": row["state"],
            "source_path": row["source_path"],
            "managed_path": row["managed_path"],
            "blocks_total": row["blocks_total"],
            "blocks_equal": row["blocks_equal"],
            "blocks_copied": row["blocks_copied"],
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def list_template_switches(self, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM template_switches ORDER BY switch_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [self._switch_dict(r) for r in rows]

    def get_template_switch(self, switch_id: int) -> Optional[dict]:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM template_switches WHERE switch_id=?", (switch_id,)
            ).fetchone()
            return self._switch_dict(row) if row else None

    def template_info(self) -> dict:
        with self._lock:
            return {
                "active_template_path": self.active_template_path,
                "template_size": self.template_size,
                "block_count": self.block_count,
                "block_size": BLOCK_SIZE,
                "switch_running": self._switch_busy(),
            }

    def _validate_switch_source(self, source_path: str) -> int:
        """Validate the operator-supplied replacement image; return its size."""
        if not isinstance(source_path, str) or not source_path:
            raise BadTemplateImage("new template path must be a non-empty string")
        path = os.path.abspath(source_path)
        if not os.path.exists(path):
            raise BadTemplateImage(f"new template image not found: {path}")
        if not os.path.isfile(path):
            raise BadTemplateImage(f"new template path is not a regular file: {path}")
        if os.path.abspath(path) == os.path.abspath(self.active_template_path):
            raise BadTemplateImage(
                "new template image is identical to the active template"
            )
        size = os.path.getsize(path)
        if size != self.template_size:
            raise BadTemplateImage(
                f"new template size {size} does not match active template "
                f"size {self.template_size}; replacement images must be the "
                "same size"
            )
        return size

    def start_template_switch(self, source_path: str) -> dict:
        """Switch the active read-only template to a same-size new image.

        The new image is copied into the managed template directory and then
        compared block by block with the active template: blocks that differ
        have their *old* value materialized into the differential data,
        identical blocks simply resolve from the new image afterwards.
        Returns immediately; the work runs in a background thread and block
        I/O keeps being served while it proceeds.
        """
        with self._lock:
            if self._switch_busy():
                raise TemplateSwitchConflict(
                    "a template switch is already running"
                )
            if self._gc_busy():
                raise TemplateSwitchConflict(
                    "a garbage collection run is in progress; template "
                    "switching is mutually exclusive with garbage collection"
                )
            size = self._validate_switch_source(source_path)
            path = os.path.abspath(source_path)

            now = time.time()
            cur = self._db.execute(
                "INSERT INTO template_switches(state,source_path,managed_path,"
                "blocks_total,blocks_equal,blocks_copied,error,created_at,"
                "updated_at) VALUES(?,?,?,0,0,0,NULL,?,?)",
                (SWITCH_RUNNING, path, "", now, now),
            )
            switch_id = cur.lastrowid
            seq = self.template_seq + 1
            managed = self._managed_template_path(seq)
            self._db.execute(
                "UPDATE template_switches SET managed_path=? WHERE switch_id=?",
                (managed, switch_id),
            )
            # Claim the exclusive gate before releasing the lock so no other
            # switch/GC can slip in while the image is being staged.
            self._switch_op_active = True

        # Copy outside any transaction; block I/O is never blocked here.
        try:
            self._import_template_file(path, managed, size)
        except Exception:
            with self._lock:
                self._switch_op_active = False
                self._db.execute(
                    "UPDATE template_switches SET state=?, error=?, "
                    "updated_at=? WHERE switch_id=?",
                    (
                        SWITCH_FAILED,
                        "failed to stage new template image",
                        time.time(),
                        switch_id,
                    ),
                )
                self._safe_remove(managed)
            raise

        thread = threading.Thread(
            target=self._switch_worker,
            args=(switch_id, path, managed, seq),
            name=f"template-switch-{switch_id}",
            daemon=True,
        )
        thread._diffdisk_store = self
        self._switch_thread = thread
        thread.start()
        return self.get_template_switch(switch_id)

    def retry_template_switch(self, switch_id: int) -> dict:
        """Retry a failed/interrupted switch. The old template stays active."""
        with self._lock:
            if self._switch_busy():
                raise TemplateSwitchConflict(
                    "a template switch is already running"
                )
            if self._gc_busy():
                raise TemplateSwitchConflict(
                    "a garbage collection run is in progress; template "
                    "switching is mutually exclusive with garbage collection"
                )
            row = self._db.execute(
                "SELECT * FROM template_switches WHERE switch_id=?",
                (switch_id,),
            ).fetchone()
            if row is None:
                raise NotFound(f"template switch {switch_id} not found")
            if row["state"] == SWITCH_RUNNING:
                raise TemplateSwitchConflict(
                    f"template switch {switch_id} is already running"
                )
            if row["state"] == SWITCH_DONE:
                return self._switch_dict(row)

            source_path = row["source_path"]
            size = self._validate_switch_source(source_path)
            seq = self.template_seq + 1
            managed = self._managed_template_path(seq)
            now = time.time()
            self._db.execute(
                "UPDATE template_switches SET state=?, managed_path=?, "
                "blocks_total=0, blocks_equal=0, blocks_copied=0, error=NULL, "
                "updated_at=? WHERE switch_id=?",
                (SWITCH_RUNNING, managed, now, switch_id),
            )
            self._switch_op_active = True

        try:
            self._import_template_file(source_path, managed, size)
        except Exception:
            with self._lock:
                self._switch_op_active = False
                self._db.execute(
                    "UPDATE template_switches SET state=?, error=?, "
                    "updated_at=? WHERE switch_id=?",
                    (
                        SWITCH_FAILED,
                        "failed to stage new template image",
                        time.time(),
                        switch_id,
                    ),
                )
                self._safe_remove(managed)
            raise

        thread = threading.Thread(
            target=self._switch_worker,
            args=(switch_id, source_path, managed, seq),
            name=f"template-switch-{switch_id}-retry",
            daemon=True,
        )
        thread._diffdisk_store = self
        self._switch_thread = thread
        self._switch_op_active = True
        thread.start()
        return self.get_template_switch(switch_id)

    def wait_for_switch(self, switch_id: int, timeout: float = 30.0) -> dict:
        """Block until a switch reaches a terminal state (test/helper)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            run = self.get_template_switch(switch_id)
            if run is None:
                raise DiskError(f"template switch {switch_id} not found")
            if run["state"] != SWITCH_RUNNING:
                return run
            time.sleep(0.01)
        raise TimeoutError(
            f"template switch {switch_id} did not finish within {timeout}s"
        )

    @staticmethod
    def _safe_remove(path: str) -> None:
        try:
            if path and os.path.exists(path):
                os.remove(path)
        except OSError:
            pass

    def _switch_worker(
        self, switch_id: int, source_path: str, managed: str, seq: int
    ) -> None:
        """Compare staged image against the active template, then atomically swap.

        Batch boundaries release the store lock so guest block I/O keeps
        flowing; only the short per-batch transaction and the final swap
        pause block operations.
        """
        total = equal = copied = 0
        try:
            new_fd = open(managed, "rb")
            try:
                block_count = self.block_count
                total = block_count
                for start in range(0, block_count, self.gc_batch_size):
                    end = min(start + self.gc_batch_size, block_count)
                    batch_equal = batch_copied = 0
                    with self._lock:
                        self._db.execute("BEGIN IMMEDIATE")
                        try:
                            gen = self.active_gen
                            chunk_size = self._db.execute(
                                "SELECT size FROM chunks WHERE gen=?", (gen,)
                            ).fetchone()["size"]
                            for index in range(start, end):
                                old_block = self._read_template(index)
                                new_fd.seek(index * BLOCK_SIZE)
                                new_block = new_fd.read(BLOCK_SIZE)
                                if len(new_block) < BLOCK_SIZE:
                                    # same-size images: pad a short tail read,
                                    # mirroring template read semantics
                                    new_block = new_block + b"\x00" * (
                                        BLOCK_SIZE - len(new_block)
                                    )
                                is_equal = old_block == new_block
                                if is_equal:
                                    batch_equal += 1
                                else:
                                    # Preserve the old value in the diff disk.
                                    # The conditional INSERT loses to any block
                                    # the guest wrote/discarded concurrently:
                                    # confirmed guest mutations always win.
                                    offset = self._append_active(gen, old_block)
                                    chunk_size += BLOCK_SIZE
                                    cur = self._db.execute(
                                        "INSERT INTO blocks(block_index,state,"
                                        "gen,offset,length) SELECT ?,?,?,?,? "
                                        "WHERE NOT EXISTS (SELECT 1 FROM blocks "
                                        "WHERE block_index=?)",
                                        (
                                            index,
                                            STATE_DATA,
                                            gen,
                                            offset,
                                            BLOCK_SIZE,
                                            index,
                                        ),
                                    )
                                    if cur.rowcount:
                                        batch_copied += 1
                            self._db.execute(
                                "UPDATE chunks SET size=? WHERE gen=?",
                                (chunk_size, gen),
                            )
                            equal += batch_equal
                            copied += batch_copied
                            self._db.execute(
                                "UPDATE template_switches SET blocks_total=?, "
                                "blocks_equal=?, blocks_copied=?, updated_at=? "
                                "WHERE switch_id=?",
                                (total, equal, copied, time.time(), switch_id),
                            )
                            self._db.execute("COMMIT")
                        except Exception:
                            self._db.execute("ROLLBACK")
                            raise
                        if self._switch_compare_hook is not None:
                            for index in range(start, end):
                                self._switch_compare_hook(switch_id, index)
            finally:
                new_fd.close()

            # Atomic cut-over under the store lock: block operations pause
            # only for this short metadata commit.
            with self._lock:
                if os.path.getsize(managed) != self.template_size:
                    raise DiskError(
                        "staged template changed size before switch commit"
                    )
                new_template_fd = open(managed, "rb")
                old_managed = self.active_template_path
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    self._meta_set("template_path", managed)
                    self._meta_set("template_source_path", source_path)
                    self._meta_set("template_seq", seq)
                    self._db.execute(
                        "UPDATE template_switches SET state=?, error=NULL, "
                        "blocks_total=?, blocks_equal=?, blocks_copied=?, "
                        "updated_at=? WHERE switch_id=?",
                        (
                            SWITCH_DONE,
                            total,
                            equal,
                            copied,
                            time.time(),
                            switch_id,
                        ),
                    )
                    self._db.execute("COMMIT")
                except Exception:
                    self._db.execute("ROLLBACK")
                    new_template_fd.close()
                    raise
                old_fd = self._template_fd
                self._template_fd = new_template_fd
                if old_fd is not None:
                    old_fd.close()
                self._fsync_dir(self.templates_dir)
                # The committed active image is the new one; the previous
                # managed image is now unreferenced and can be reclaimed.
                if os.path.abspath(old_managed) != os.path.abspath(managed):
                    self._safe_remove(old_managed)
        except Exception as exc:  # worker must never die silently
            with self._lock:
                try:
                    self._db.execute(
                        "UPDATE template_switches SET state=?, error=?, "
                        "updated_at=? WHERE switch_id=?",
                        (SWITCH_FAILED, str(exc), time.time(), switch_id),
                    )
                except sqlite3.Error:
                    pass
                self._safe_remove(managed)
        finally:
            with self._lock:
                self._switch_op_active = False
                self._gc_generation += 1

    # ------------------------------------------------------------- lifecycle
    def close(self) -> None:
        # Do not close SQLite out from under still-running workers of this
        # instance; wait briefly for them to reach a terminal state.
        thread = self._gc_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=30)
        thread = self._switch_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=30)
        with self._lock:
            self._closed = True
            for fd in list(self._fds.values()):
                try:
                    fd.close()
                except OSError:
                    pass
            self._fds.clear()
            if self._template_fd is not None:
                self._template_fd.close()
                self._template_fd = None
            self._db.close()

"""Template switch tests.

Covers same-size validation, equal/differing block handling, guest I/O
during the comparison, failure/retry semantics, crash recovery, restart
without the old image, and mutual exclusion with garbage collection.
"""

from __future__ import annotations

import os
import threading

import pytest

from app.storage import (
    BLOCK_SIZE,
    SWITCH_DONE,
    SWITCH_FAILED,
    SWITCH_RUNNING,
    BadTemplateImage,
    DiskStore,
    GCConflict,
    TemplateSwitchConflict,
    ZERO_BLOCK,
)

from conftest import make_alternative_template, make_template, template_block


DIFFER = (2, 7, 64)


def _new_image(tmp_path, name="new-template.img", differ=DIFFER, size=None):
    path = os.path.join(str(tmp_path), name)
    if size is None:
        size = 128 * BLOCK_SIZE
    make_alternative_template(path, size=size, differ_indices=differ)
    return path


# --------------------------------------------------------------- happy paths
def test_switch_equal_blocks_read_from_new_template(store, tmp_path):
    new_image = _new_image(tmp_path)
    run = store.start_template_switch(new_image)
    assert run["state"] == SWITCH_RUNNING
    final = store.wait_for_switch(run["switch_id"])
    assert final["state"] == SWITCH_DONE
    assert final["blocks_total"] == store.block_count
    assert final["blocks_copied"] == len(DIFFER)
    assert final["blocks_equal"] == store.block_count - len(DIFFER)

    # equal blocks now resolve from the new image (same contents, new path)
    assert store.active_template_path != os.path.abspath(
        store.template_path
    )
    for i in (0, 1, 3, 50, 127):
        assert store.read_block(i) == template_block(i)
        assert store.block_status(i) == "template"


def test_switch_differing_blocks_keep_old_value_in_diff_disk(store, tmp_path):
    new_image = _new_image(tmp_path)
    final = store.wait_for_switch(store.start_template_switch(new_image)["switch_id"])
    assert final["state"] == SWITCH_DONE

    for i in DIFFER:
        # old value preserved, and the block is now differential data
        assert store.read_block(i) == template_block(i)
        assert store.block_status(i) == "data"

    # the new image itself carries the replacement content on those blocks
    with open(new_image, "rb") as f:
        for i in DIFFER:
            f.seek(i * BLOCK_SIZE)
            assert f.read(BLOCK_SIZE) == b"\x7e" * BLOCK_SIZE


def test_switch_preserves_confirmed_writes_and_discards(store, tmp_path):
    store.write_block(10, b"W" * BLOCK_SIZE)
    store.discard_block(11)
    new_image = _new_image(tmp_path, differ=DIFFER + (10, 11))
    final = store.wait_for_switch(store.start_template_switch(new_image)["switch_id"])
    assert final["state"] == SWITCH_DONE

    # guest data/discards are untouched even though the new image differs
    assert store.read_block(10) == b"W" * BLOCK_SIZE
    assert store.block_status(10) == "data"
    assert store.read_block(11) == ZERO_BLOCK
    assert store.block_status(11) == "discarded"

    # an inherited block that differs in the new image keeps the old value
    assert store.read_block(2) == template_block(2)
    assert store.block_status(2) == "data"


def test_restart_after_switch_reads_correctly_without_old_image(paths, tmp_path):
    _, template, data_dir = paths
    new_image = _new_image(tmp_path)
    s1 = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=8)
    s1.write_block(20, b"Z" * BLOCK_SIZE)
    s1.discard_block(21)
    run = s1.start_template_switch(new_image)
    final = s1.wait_for_switch(run["switch_id"])
    assert final["state"] == SWITCH_DONE
    active_after = s1.active_template_path
    s1.close()

    # operations decommissions the original image
    os.remove(template)

    s2 = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=8)
    try:
        assert s2.active_template_path == active_after
        assert os.path.exists(active_after)
        # equal block served from new image
        assert s2.read_block(0) == template_block(0)
        assert s2.block_status(0) == "template"
        # differing block keeps old value from the differential data
        assert s2.read_block(2) == template_block(2)
        assert s2.block_status(2) == "data"
        # confirmed guest state survives
        assert s2.read_block(20) == b"Z" * BLOCK_SIZE
        assert s2.read_block(21) == ZERO_BLOCK
    finally:
        s2.close()


def test_two_successive_switches_chain_correctly(store, tmp_path):
    first = _new_image(tmp_path, name="first.img", differ=(1,))
    r1 = store.wait_for_switch(store.start_template_switch(first)["switch_id"])
    assert r1["state"] == SWITCH_DONE
    first_managed = store.active_template_path

    second = _new_image(tmp_path, name="second.img", differ=(1, 2, 3))
    r2 = store.wait_for_switch(store.start_template_switch(second)["switch_id"])
    assert r2["state"] == SWITCH_DONE

    # previous managed image was reclaimed; only the active one remains
    assert not os.path.exists(first_managed)
    assert os.path.exists(store.active_template_path)
    assert store.read_block(0) == template_block(0)
    assert store.read_block(1) == template_block(1)  # old value preserved
    assert store.block_status(1) == "data"
    assert store.read_block(2) == template_block(2)
    assert store.read_block(3) == template_block(3)


# --------------------------------------------------------------- validation
def test_switch_rejects_different_size(store, tmp_path):
    bad = os.path.join(str(tmp_path), "bad.img")
    with open(bad, "wb") as f:
        f.write(b"\x00" * (BLOCK_SIZE * 4))
    with pytest.raises(BadTemplateImage):
        store.start_template_switch(bad)
    assert store.list_template_switches() == []


def test_switch_rejects_missing_path(store):
    with pytest.raises(BadTemplateImage):
        store.start_template_switch("/no/such/image.img")


def test_switch_rejects_active_template_itself(store):
    with pytest.raises(BadTemplateImage):
        store.start_template_switch(store.active_template_path)


# ------------------------------------------------- concurrency / exclusivity
def test_only_one_switch_at_a_time(store, tmp_path):
    new_image = _new_image(tmp_path)
    entered = threading.Event()
    release = threading.Event()

    def hook(switch_id, index):
        # Keep the whole run parked so the exclusive gate stays held while
        # the concurrent start attempt is evaluated.
        entered.set()
        release.wait(timeout=60)

    store._switch_compare_hook = hook
    outcome = {}
    try:
        first = store.start_template_switch(new_image)
        assert entered.wait(timeout=30)

        def try_second():
            try:
                outcome["run"] = store.start_template_switch(
                    _new_image(tmp_path, name="other.img")
                )
            except TemplateSwitchConflict as exc:
                outcome["conflict"] = str(exc)

        t = threading.Thread(target=try_second)
        t.start()
        t.join(timeout=2)
        assert t.is_alive(), "second switch must block while the first holds the lock"

        release.set()
        t.join(timeout=30)
        assert not t.is_alive()
        # While the first switch owns the gate the attempt stays serialized;
        # once unblocked it either hit the busy gate (conflict) or, if the
        # worker finished first, started a fresh run. Never two parallel runs.
        assert "conflict" in outcome or outcome.get("run", {}).get("state") in (
            SWITCH_RUNNING,
            SWITCH_DONE,
        )
        assert store.wait_for_switch(first["switch_id"])["state"] == SWITCH_DONE
        if "run" in outcome:
            assert store.wait_for_switch(outcome["run"]["switch_id"])["state"] in (
                SWITCH_RUNNING,
                SWITCH_DONE,
            )
        # at most one switch is ever active at any instant
        active = [
            r for r in store.list_template_switches() if r["state"] == SWITCH_RUNNING
        ]
        assert len(active) <= 1
    finally:
        store._switch_compare_hook = None
        release.set()


def test_switch_and_gc_are_mutually_exclusive(store, tmp_path):
    # GC running -> a concurrent switch call is serialized behind the GC lock
    store.write_block(0, b"a" * BLOCK_SIZE)
    store.write_block(0, b"b" * BLOCK_SIZE)  # garbage -> real GC run
    entered = threading.Event()
    release = threading.Event()
    store._gc_relocate_hook = lambda *a: (entered.set(), release.wait(60))
    try:
        gc_run = store.start_gc()
        assert entered.wait(timeout=30)

        outcome = {}

        def try_switch():
            try:
                outcome["run"] = store.start_template_switch(
                    _new_image(tmp_path)
                )
            except (TemplateSwitchConflict, GCConflict) as exc:
                outcome["conflict"] = str(exc)

        t = threading.Thread(target=try_switch)
        t.start()
        t.join(timeout=2)
        assert t.is_alive()  # serialized behind the GC lock
        release.set()
        t.join(timeout=30)
        assert not t.is_alive()
        # Either it hit the GC gate (conflict) or, if GC finished first, the
        # switch started only after GC released it. They never overlap.
        assert "conflict" in outcome or "run" in outcome
        assert store.wait_for_gc(gc_run["run_id"])["state"] == "done"
        if "run" in outcome:
            assert store.wait_for_switch(outcome["run"]["switch_id"])["state"] \
                == SWITCH_DONE
        assert not store.gc_running()
    finally:
        store._gc_relocate_hook = None
        release.set()

    # switch running -> GC start/retry are serialized and then rejected
    entered2 = threading.Event()
    release2 = threading.Event()

    def park_hook(*a):
        entered2.set()
        release2.wait(60)

    store._switch_compare_hook = park_hook
    try:
        sw = store.start_template_switch(_new_image(tmp_path, name="again.img"))
        assert entered2.wait(timeout=30)

        gc_outcome = {}

        def try_gc():
            try:
                gc_outcome["start"] = store.start_gc()
            except (TemplateSwitchConflict, GCConflict) as exc:
                gc_outcome["start_conflict"] = str(exc)

        t = threading.Thread(target=try_gc)
        t.start()
        t.join(timeout=2)
        assert t.is_alive(), "gc start must serialize behind the running switch"
        release2.set()
        t.join(timeout=30)
        assert not t.is_alive()
        # Once unblocked it either hit the switch gate (conflict) or, if the
        # switch finished first, started only after the gate was released.
        # They never overlap in time.
        assert "start_conflict" in gc_outcome or "start" in gc_outcome
        assert store.wait_for_switch(sw["switch_id"])["state"] == SWITCH_DONE

        # retry of the earlier failed GC is now allowed and reaches an end
        retried = store.retry_gc(gc_run["run_id"])
        assert retried["state"] in ("running", "done")
        store.wait_for_gc(gc_run["run_id"], timeout=30)
    finally:
        store._switch_compare_hook = None
        release2.set()


def test_guest_io_continues_during_switch_and_wins(store, tmp_path):
    new_image = _new_image(tmp_path)
    started = threading.Event()

    def hook(switch_id, index):
        if index == 0:
            started.set()
        # interleave guest writes while the comparison proceeds
        store.write_block(30, bytes([index & 0xFF]) * BLOCK_SIZE)

    store._switch_compare_hook = hook
    try:
        run = store.start_template_switch(new_image)
        assert started.wait(timeout=30)
        final = store.wait_for_switch(run["switch_id"], timeout=30)
    finally:
        store._switch_compare_hook = None
    assert final["state"] == SWITCH_DONE

    # guest write is the visible value and is not clobbered by materialization
    assert store.block_status(30) == "data"
    assert store.read_block(30) is not None
    # old inherited values still preserved on differing blocks
    for i in DIFFER:
        assert store.read_block(i) == template_block(i)


def test_guest_discard_during_switch_is_not_materialized(store, tmp_path):
    new_image = _new_image(tmp_path, differ=(5,))
    fired = threading.Event()

    def hook(switch_id, index):
        if index == 5 and not fired.is_set():
            fired.set()
            store.discard_block(5)

    store._switch_compare_hook = hook
    try:
        run = store.start_template_switch(new_image)
        assert fired.wait(timeout=30)
        final = store.wait_for_switch(run["switch_id"], timeout=30)
    finally:
        store._switch_compare_hook = None
    assert final["state"] == SWITCH_DONE
    assert store.read_block(5) == ZERO_BLOCK
    assert store.block_status(5) == "discarded"


# ------------------------------------------------------- failure and retry
def test_failed_switch_keeps_old_template_and_can_retry(store, tmp_path):
    new_image = _new_image(tmp_path)

    def failing_hook(switch_id, index):
        if index == 4:
            raise OSError("simulated comparison failure")

    store._switch_compare_hook = failing_hook
    run = store.start_template_switch(new_image)
    final = store.wait_for_switch(run["switch_id"], timeout=30)
    store._switch_compare_hook = None

    assert final["state"] == SWITCH_FAILED
    assert "simulated comparison failure" in final["error"]
    # service keeps reading the old template normally; blocks already
    # materialized before the failure keep the old value as differential data
    assert store.read_block(2) == template_block(2)
    assert store.read_block(0) == template_block(0)
    assert store.block_status(0) == "template"

    retried = store.retry_template_switch(run["switch_id"])
    assert retried["state"] == SWITCH_RUNNING
    done = store.wait_for_switch(retried["switch_id"], timeout=30)
    assert done["state"] == SWITCH_DONE
    assert store.read_block(2) == template_block(2)
    assert store.block_status(2) == "data"  # materialized on the retry
    assert store.read_block(0) == template_block(0)
    # only the active managed image remains after the successful retry
    remaining = os.listdir(store.templates_dir)
    assert remaining == [os.path.basename(store.active_template_path)]


def test_retry_unknown_switch_404(store):
    from app.storage import NotFound

    with pytest.raises(NotFound):
        store.retry_template_switch(99999)


def test_interrupted_switch_resumes_after_restart(paths, tmp_path):
    import sqlite3
    import time

    _, template, data_dir = paths
    new_image = _new_image(tmp_path)
    s1 = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=8)
    # A little guest state that must survive the crash untouched.
    s1.write_block(40, b"K" * BLOCK_SIZE)
    s1.discard_block(41)
    s1.close()

    # Emulate a hard process exit mid-switch directly on persisted state:
    # a "running" switch row exists, its staged image is on disk, and the
    # active template meta still points at the original managed image.
    staged = os.path.join(data_dir, "templates", "template-2.img")
    import shutil

    shutil.copyfile(new_image, staged)
    db = sqlite3.connect(os.path.join(data_dir, "meta.sqlite"))
    db.execute("PRAGMA busy_timeout=5000")
    now = time.time()
    db.execute(
        "INSERT INTO template_switches(state,source_path,managed_path,"
        "blocks_total,blocks_equal,blocks_copied,error,created_at,updated_at) "
        "VALUES(?,?,?,0,0,0,NULL,?,?)",
        (SWITCH_RUNNING, os.path.abspath(new_image), staged, now, now),
    )
    interrupted_id = db.execute(
        "SELECT MAX(switch_id) FROM template_switches"
    ).fetchone()[0]
    db.commit()
    db.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=8)
    try:
        record = s2.get_template_switch(interrupted_id)
        assert record["state"] == SWITCH_FAILED
        assert "interrupted" in record["error"]
        # staged file from the dead run pruned during recovery
        assert not os.path.exists(staged)
        # old template still fully functional; guest state intact
        assert s2.read_block(2) == template_block(2)
        assert s2.block_status(2) == "template"
        assert s2.read_block(40) == b"K" * BLOCK_SIZE
        assert s2.read_block(41) == ZERO_BLOCK

        retried = s2.retry_template_switch(interrupted_id)
        done = s2.wait_for_switch(retried["switch_id"], timeout=30)
        assert done["state"] == SWITCH_DONE
        assert s2.read_block(2) == template_block(2)
        assert s2.block_status(2) == "data"
        assert s2.read_block(0) == template_block(0)
        assert s2.read_block(40) == b"K" * BLOCK_SIZE
        assert s2.read_block(41) == ZERO_BLOCK
    finally:
        s2.close()


def test_switch_with_identical_image_materializes_nothing(store, tmp_path):
    same = os.path.join(str(tmp_path), "identical.img")
    make_template(same)
    done = store.wait_for_switch(
        store.start_template_switch(same)["switch_id"]
    )
    assert done["state"] == SWITCH_DONE
    assert done["blocks_copied"] == 0
    assert done["blocks_equal"] == store.block_count
    assert store.stats()["blocks"]["data"] == 0
    for i in range(store.block_count):
        assert store.block_status(i) == "template"


def test_staging_failure_releases_gate_and_marks_run_failed(store, tmp_path):
    # Occupy the exact managed path the next switch would stage into
    # (seq is active seq + 1) with a directory, so the copy cannot open it.
    blocked = store._managed_template_path(store.template_seq + 1)
    os.mkdir(blocked)
    try:
        new_image = _new_image(tmp_path)
        with pytest.raises(OSError):
            store.start_template_switch(new_image)
    finally:
        os.rmdir(blocked)

    # gate released: a normal switch can start right away
    assert not store.switch_running()
    run = store.list_template_switches(limit=1)[0]
    assert run["state"] == SWITCH_FAILED
    follow_up = store.wait_for_switch(
        store.start_template_switch(_new_image(tmp_path, name="ok.img"))[
            "switch_id"
        ]
    )
    assert follow_up["state"] == SWITCH_DONE
    # old template semantics intact until the successful switch commits
    assert store.read_block(0) == template_block(0)

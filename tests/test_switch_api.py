"""End-to-end HTTP tests for the template-switch API."""

from __future__ import annotations

import os
import time

import pytest
from fastapi.testclient import TestClient

from app import main
from app.storage import BLOCK_SIZE

from conftest import make_alternative_template, template_block


DIFFER = (2, 7, 64)


@pytest.fixture
def client(paths, monkeypatch):
    _, template, data_dir = paths
    monkeypatch.setenv("DIFF_DISK_DATA", data_dir)
    monkeypatch.setenv("DIFF_DISK_TEMPLATE", template)
    monkeypatch.setenv("DIFF_DISK_GC_BATCH", "8")
    monkeypatch.setenv("DIFF_DISK_MAX_BODY_BYTES", str(BLOCK_SIZE * 4))
    from app import config

    monkeypatch.setattr(config, "settings", config.load_settings())
    with TestClient(main.app) as c:
        yield c


def _new_image(tmp_path, name="new-template.img", differ=DIFFER):
    path = os.path.join(str(tmp_path), name)
    make_alternative_template(path, differ_indices=differ)
    return path


def _wait_terminal(client, url, timeout=30.0):
    deadline = time.time() + timeout
    body = None
    while time.time() < deadline:
        r = client.get(url)
        assert r.status_code == 200
        body = r.json()
        if body["state"] != "running":
            return body
        time.sleep(0.03)
    raise AssertionError(f"{url} did not finish: {body}")


def test_template_info_and_health_report_switch_state(client):
    r = client.get("/v1/template")
    assert r.status_code == 200
    info = r.json()
    assert info["template_size"] == 128 * BLOCK_SIZE
    assert info["block_count"] == 128
    assert info["switch_running"] is False
    assert os.path.exists(info["active_template_path"])

    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["switch_running"] is False


def test_full_switch_lifecycle_over_http(client, tmp_path):
    new_image = _new_image(tmp_path)

    # confirmed guest state that must survive the switch
    client.put("/v1/blocks/10", content=b"W" * BLOCK_SIZE)
    client.post("/v1/blocks/11/discard")

    r = client.post("/v1/template/switch", json={"path": new_image})
    assert r.status_code == 200
    run = r.json()
    assert run["state"] == "running"
    switch_id = run["switch_id"]

    final = _wait_terminal(client, f"/v1/template/switches/{switch_id}")
    assert final["state"] == "done"
    assert final["blocks_copied"] == len(DIFFER)
    assert final["blocks_equal"] == 128 - len(DIFFER)

    # list + get endpoints
    listed = client.get("/v1/template/switches").json()
    assert any(s["switch_id"] == switch_id for s in listed)

    # equal blocks resolve from the new managed image
    assert client.get("/v1/blocks/0").content == template_block(0)
    assert client.get("/v1/blocks/0").headers["X-Block-State"] == "template"
    # differing inherited blocks keep their old value, now differential data
    for i in DIFFER:
        assert client.get(f"/v1/blocks/{i}").content == template_block(i)
        assert client.get(f"/v1/blocks/{i}").headers["X-Block-State"] == "data"
    # guest state untouched
    assert client.get("/v1/blocks/10").content == b"W" * BLOCK_SIZE
    assert client.get("/v1/blocks/11").content == b"\x00" * BLOCK_SIZE


def test_switch_rejects_bad_size_and_missing_path(client, tmp_path):
    bad = os.path.join(str(tmp_path), "bad.img")
    with open(bad, "wb") as f:
        f.write(b"\x00" * BLOCK_SIZE)
    r = client.post("/v1/template/switch", json={"path": bad})
    assert r.status_code == 400
    assert r.json()["error"] == "BadTemplateImage"

    r = client.post(
        "/v1/template/switch", json={"path": "/no/such/image.img"}
    )
    assert r.status_code == 400
    assert r.json()["error"] == "BadTemplateImage"


def test_switch_unknown_id_404_and_retry_flow(client, tmp_path):
    r = client.post("/v1/template/switches/99999/retry")
    assert r.status_code == 404
    assert r.json()["error"] == "NotFound"

    # drive a failure through the storage hook, then retry over HTTP
    store = main.store
    store._switch_compare_hook = lambda *a: (_ for _ in ()).throw(
        OSError("simulated failure")
    )
    run = client.post(
        "/v1/template/switch", json={"path": _new_image(tmp_path, name="r.img")}
    ).json()
    failed = _wait_terminal(client, f"/v1/template/switches/{run['switch_id']}")
    store._switch_compare_hook = None
    assert failed["state"] == "failed"
    assert "simulated failure" in failed["error"]

    r = client.post(f"/v1/template/switches/{run['switch_id']}/retry")
    assert r.status_code == 200
    done = _wait_terminal(client, f"/v1/template/switches/{run['switch_id']}")
    assert done["state"] == "done"
    assert client.get("/v1/blocks/2").content == template_block(2)


def test_switch_and_gc_conflict_over_http(client, tmp_path):
    import threading

    # real GC: create garbage and park the worker holding the lock
    client.put("/v1/blocks/1", content=b"x" * BLOCK_SIZE)
    client.put("/v1/blocks/1", content=b"y" * BLOCK_SIZE)
    entered = threading.Event()
    release = threading.Event()
    main.store._gc_relocate_hook = lambda *a: (entered.set(), release.wait(60))

    try:
        gc = client.post("/v1/gc/start").json()
        assert entered.wait(30)

        outcome = {}

        def do_switch():
            outcome["resp"] = client.post(
                "/v1/template/switch", json={"path": _new_image(tmp_path)}
            )

        t = threading.Thread(target=do_switch)
        t.start()
        t.join(timeout=2)
        assert t.is_alive()  # serialized behind the GC lock
        release.set()
        t.join(timeout=30)
        assert not t.is_alive()
        # conflict (409) while GC owns the gate, or started after it finished
        assert outcome["resp"].status_code in (200, 409)
        _wait_terminal(client, f"/v1/gc/runs/{gc['run_id']}")
        if outcome["resp"].status_code == 200:
            sid = outcome["resp"].json()["switch_id"]
            _wait_terminal(client, f"/v1/template/switches/{sid}")
    finally:
        main.store._gc_relocate_hook = None
        release.set()


def test_openapi_documents_switch_endpoints(client):
    paths = client.get("/openapi.json").json()["paths"]
    assert "/v1/template/switch" in paths
    assert "/v1/template/switches/{switch_id}/retry" in paths
    assert "/v1/template" in paths

from __future__ import annotations

import threading
import time

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app

BLOCK = 4096


def _app(tmp_path, blocks: int = 8, **overrides):
    backup = tmp_path / "backup.img"
    with open(backup, "wb") as fh:
        for i in range(blocks):
            fh.write(bytes([(i + 1) % 256]) * BLOCK)
    kwargs = dict(
        state_dir=tmp_path,
        disk_path=tmp_path / "disk.img",
        db_path=tmp_path / "state.db",
        backup_path=backup,
        fsync=False,
        backfill_retry_seconds=0.05,
        enable_faults=True,
        auto_resume_backfill=False,
    )
    kwargs.update(overrides)
    return create_app(Settings(**kwargs))


def test_health_and_status(tmp_path):
    with TestClient(_app(tmp_path)) as client:
        assert client.get("/v1/healthz").json() == {"status": "ok"}
        body = client.get("/v1/disk").json()
        assert body["block_size"] == BLOCK
        assert body["total_blocks"] == 8
        assert body["landed_blocks"] == 0
        assert body["backup"]["available"] is True


def test_put_get_block(tmp_path):
    with TestClient(_app(tmp_path)) as client:
        payload = b"P" * BLOCK
        resp = client.put("/v1/disk/blocks/2", content=payload)
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"block": 2, "written_bytes": BLOCK, "landed": True, "source": "write"}

        resp = client.get("/v1/disk/blocks/2")
        assert resp.status_code == 200
        assert resp.content == payload
        assert resp.headers["x-block-source"] == "disk"

        # Unwritten block is served from the backup.
        resp = client.get("/v1/disk/blocks/3")
        assert resp.content == b"\x04" * BLOCK
        assert resp.headers["x-block-source"] == "backup"

        meta = client.get("/v1/disk/blocks/2/meta").json()
        assert meta["landed"] is True and meta["record"]["source"] == "write"


def test_put_requires_exact_block(tmp_path):
    with TestClient(_app(tmp_path)) as client:
        assert client.put("/v1/disk/blocks/0", content=b"x" * (BLOCK - 1)).status_code == 400
        assert client.put("/v1/disk/blocks/0", content=b"x" * (BLOCK + 1)).status_code == 400
        # offset must match the block index
        assert (
            client.put(f"/v1/disk/blocks/1?offset={2 * BLOCK}", content=b"x" * BLOCK).status_code
            == 400
        )
        assert client.put(f"/v1/disk/blocks/1?offset={BLOCK}", content=b"x" * BLOCK).status_code == 200


def test_out_of_range(tmp_path):
    with TestClient(_app(tmp_path)) as client:
        assert client.get("/v1/disk/blocks/8").status_code == 416
        assert client.put("/v1/disk/blocks/8", content=b"x" * BLOCK).status_code == 416


def test_slow_read_does_not_block_write_over_http(tmp_path):
    app = _app(tmp_path, 8)
    with TestClient(app) as client:
        client.post("/v1/faults", json={"block_delays": {"0": 1.5}})

        slow_result: dict = {}

        def slow_read():
            t0 = time.time()
            resp = client.get("/v1/disk/blocks/0")
            slow_result["status"] = resp.status_code
            slow_result["body"] = resp.content
            slow_result["headers"] = dict(resp.headers)
            slow_result["elapsed"] = time.time() - t0

        reader = threading.Thread(target=slow_read)
        reader.start()
        time.sleep(0.2)  # reader is now inside the slow backup read

        payload = b"HTTP" * (BLOCK // 4)
        t0 = time.time()
        put = client.put("/v1/disk/blocks/0", content=payload)
        put_elapsed = time.time() - t0
        assert put.status_code == 200, put.text
        assert put_elapsed < 1.0, f"PUT was blocked by the slow GET: {put_elapsed:.2f}s"

        reader.join(timeout=10)
        # The slow read is served from backup (it started before the write).
        assert slow_result["status"] == 200
        assert slow_result["headers"]["x-block-source"] == "backup"

        # After the write landed, reads come from the disk and return the new data.
        after = client.get("/v1/disk/blocks/0")
        assert after.content == payload
        assert after.headers["x-block-source"] == "disk"


def test_backfill_endpoints_and_progress(tmp_path):
    app = _app(tmp_path, 32)
    with TestClient(app) as client:
        started = client.post("/v1/disk/backfill/start")
        assert started.status_code == 200, started.text
        assert started.json()["active"] is True
        assert client.post("/v1/disk/backfill/start").status_code == 409

        deadline = time.time() + 5
        while time.time() < deadline:
            status = client.get("/v1/disk/backfill").json()
            if not status["active"]:
                break
            time.sleep(0.01)
        assert status["landed_blocks"] == 32
        assert status["state"] == "completed"
        assert client.get("/v1/disk").json()["fully_landed"] is True
        assert client.post("/v1/disk/backfill/stop").status_code == 409


def test_backup_offline_over_http(tmp_path):
    app = _app(tmp_path, 8)
    with TestClient(app) as client:
        client.post("/v1/faults", json={"offline": True})
        r = client.get("/v1/disk/blocks/1")
        assert r.status_code == 503
        assert r.json()["error"] == "BackupUnavailable"
        assert client.get("/v1/disk").json()["backup"]["available"] is False

        r = client.put("/v1/disk/blocks/1", content=b"O" * BLOCK)
        assert r.status_code == 200
        assert client.get("/v1/disk/blocks/1").content == b"O" * BLOCK
        assert client.get("/v1/disk/blocks/1").headers["x-block-source"] == "disk"

        client.post("/v1/faults", json={"offline": False})
        assert client.get("/v1/disk/blocks/2").status_code == 200


def test_faults_disabled_returns_error(tmp_path):
    app = _app(tmp_path, 8, enable_faults=False)
    with TestClient(app) as client:
        r = client.post("/v1/faults", json={"offline": True})
        assert r.status_code == 400
        assert r.json()["error"] == "RestorationError"


def test_copy_overlap_over_http(tmp_path):
    with TestClient(_app(tmp_path, 8)) as client:
        # Fill everything from the backup, then copy a range onto itself+1.
        client.post("/v1/disk/backfill/start")
        deadline = time.time() + 5
        while time.time() < deadline and client.get("/v1/disk/backfill").json()["active"]:
            time.sleep(0.01)
        before = [client.get(f"/v1/disk/blocks/{b}").content for b in (1, 2, 3)]

        r = client.post("/v1/disk/copy", json={"src_block": 1, "dst_block": 2, "count": 3})
        assert r.status_code == 200, r.text
        assert r.json() == {
            "source_block": 1,
            "target_block": 2,
            "count": 3,
            "copied_bytes": 3 * BLOCK,
            "source_blocks": [1, 3],
            "target_blocks": [2, 4],
        }
        after = [client.get(f"/v1/disk/blocks/{b}").content for b in (1, 2, 3, 4)]
        assert after == [before[0], before[0], before[1], before[2]]
        assert all(
            client.get(f"/v1/disk/blocks/{b}").headers["x-block-source"] == "disk"
            for b in (2, 3, 4)
        )


def test_copy_missing_source_blocks_http(tmp_path):
    with TestClient(_app(tmp_path, 8)) as client:
        # Block 0 lands; blocks 1..3 do not.  The target blocks are landed so
        # we can prove they are untouched.
        assert client.put("/v1/disk/blocks/0", content=b"A" * BLOCK).status_code == 200
        for b in (5, 6):
            assert client.put(f"/v1/disk/blocks/{b}", content=b"T" * BLOCK).status_code == 200

        r = client.post("/v1/disk/copy", json={"src_block": 0, "dst_block": 5, "count": 3})
        assert r.status_code == 409
        body = r.json()
        assert body["error"] == "CopySourceNotLanded"
        assert body["missing_blocks"] == [1, 2]
        assert "1, 2" in body["detail"]

        assert client.get("/v1/disk/blocks/5").content == b"T" * BLOCK
        assert client.get("/v1/disk/blocks/6").content == b"T" * BLOCK


def test_copy_validation_http(tmp_path):
    with TestClient(_app(tmp_path, 8)) as client:
        base = {"src_block": 0, "dst_block": 1, "count": 1}
        assert client.post("/v1/disk/copy", json={**base, "count": 0}).status_code == 422
        assert client.post("/v1/disk/copy", json={**base, "count": 33}).status_code == 422
        assert client.post("/v1/disk/copy", json={**base, "src_block": -1}).status_code == 422
        # Ranges running off the disk are 416, not a pydantic error.
        r = client.post("/v1/disk/copy", json={**base, "src_block": 6, "count": 3})
        assert r.status_code == 416
        r = client.post("/v1/disk/copy", json={**base, "dst_block": 7, "count": 2})
        assert r.status_code == 416


def test_copy_commits_and_survives_restart_http(tmp_path):
    app = _app(tmp_path, 8)
    with TestClient(app) as client:
        client.put("/v1/disk/blocks/0", content=b"N" * BLOCK)
        client.put("/v1/disk/blocks/1", content=b"N" * BLOCK)
        r = client.post("/v1/disk/copy", json={"src_block": 0, "dst_block": 6, "count": 2})
        assert r.status_code == 200, r.text
        assert client.get("/v1/disk/blocks/6/meta").json()["record"]["source"] == "copy"
    # A new app instance over the same state dir keeps the committed copy.
    with TestClient(_app(tmp_path, 8)) as client:
        assert client.get("/v1/disk/blocks/6").content == b"N" * BLOCK
        assert client.get("/v1/disk/blocks/7").content == b"N" * BLOCK

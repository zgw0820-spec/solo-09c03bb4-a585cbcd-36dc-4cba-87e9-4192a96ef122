from __future__ import annotations

import threading
import time

from app.config import Settings
from app.engine import RestoreEngine

BLOCK = 4096


def test_shutdown_during_slow_backfill_stops_cleanly(tmp_path):
    backup = tmp_path / "backup.img"
    with open(backup, "wb") as fh:
        for i in range(8):
            fh.write(bytes([i + 1]) * BLOCK)
    settings = Settings(
        state_dir=tmp_path,
        disk_path=tmp_path / "disk.img",
        db_path=tmp_path / "state.db",
        backup_path=backup,
        fsync=False,
        enable_faults=True,
        backfill_retry_seconds=0.05,
    )
    eng = RestoreEngine(settings)
    # Block 0 fills fast; block 1 is stuck in a 5s read when we shut down.
    eng.apply_faults(block_delays={1: 5.0})
    eng.start_backfill()
    deadline = time.time() + 5
    while time.time() < deadline and eng.store.count_landed() == 0:
        time.sleep(0.01)
    while time.time() < deadline and 1 not in eng.backfill_status()["inflight_blocks"]:
        time.sleep(0.005)
    assert eng.store.count_landed() >= 1
    assert 1 in eng.backfill_status()["inflight_blocks"]

    started = time.time()
    eng.close()
    assert time.time() - started < 5.0

    # The SQLite state must be readable afterwards and the file reusable.
    eng2 = RestoreEngine(settings)
    try:
        assert 0 < eng2.store.count_landed() <= 8
    finally:
        eng2.close()


def test_stop_backfill_endpoint_semantics(tmp_path):
    backup = tmp_path / "backup.img"
    with open(backup, "wb") as fh:
        for i in range(16):
            fh.write(bytes([i + 1]) * BLOCK)
    eng = RestoreEngine(
        Settings(
            state_dir=tmp_path,
            disk_path=tmp_path / "disk.img",
            db_path=tmp_path / "state.db",
            backup_path=backup,
            fsync=False,
            enable_faults=True,
            backfill_retry_seconds=0.05,
        )
    )
    try:
        from app.errors import BackfillNotRunning

        try:
            eng.stop_backfill()
            raise AssertionError("expected BackfillNotRunning")
        except BackfillNotRunning:
            pass
        eng.apply_faults(default_delay_seconds=0.05)
        eng.start_backfill()
        time.sleep(0.05)
        status = eng.stop_backfill()
        assert status["active"] is False
        assert status["state"] == "cancelled"
        assert status["landed_blocks"] < 16
    finally:
        eng.close()


def test_workers_are_not_leaked(tmp_path):
    backup = tmp_path / "backup.img"
    with open(backup, "wb") as fh:
        for i in range(4):
            fh.write(bytes([i + 1]) * BLOCK)
    before = {t.name for t in threading.enumerate()}
    for _ in range(3):
        eng = RestoreEngine(
            Settings(
                state_dir=tmp_path,
                disk_path=tmp_path / "disk.img",
                db_path=tmp_path / "state.db",
                backup_path=backup,
                fsync=False,
                backfill_retry_seconds=0.05,
            )
        )
        eng.start_backfill()
        deadline = time.time() + 5
        while time.time() < deadline and eng.backfill_status()["active"]:
            time.sleep(0.01)
        eng.close()
    after = {t.name for t in threading.enumerate()}
    assert "backfill-worker" not in (after - before)

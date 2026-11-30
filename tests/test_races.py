"""Race tests for the backfill / client-write interaction.

The scenario the service exists for: a backup read for block *b* is very slow.
While it is in flight, a client writes *b*.  The write must land immediately,
and the backup bytes that arrive later must not overwrite it.
"""

from __future__ import annotations

import threading
import time

import pytest

from app.config import Settings
from app.engine import RestoreEngine

BLOCK = 4096


def _settings(tmp_path, blocks=8, **overrides):
    backup = tmp_path / "backup.img"
    if not backup.exists():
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
    )
    kwargs.update(overrides)
    return Settings(**kwargs)


def test_slow_backfill_read_does_not_block_write(tmp_path):
    settings = _settings(tmp_path, 8)
    eng = RestoreEngine(settings)
    try:
        eng.apply_faults(block_delays={0: 1.0})
        eng.start_backfill()

        # Wait until the worker has claimed block 0 and is inside the slow read.
        deadline = time.time() + 5
        while time.time() < deadline and 0 not in eng.backfill_status()["inflight_blocks"]:
            time.sleep(0.005)
        assert 0 in eng.backfill_status()["inflight_blocks"], "worker never claimed block 0"

        payload = b"CLIENT" * (BLOCK // 6) + b"CLIENT"[: BLOCK % 6]
        assert len(payload) == BLOCK
        started = time.time()
        eng.write_block(0, payload)
        write_elapsed = time.time() - started
        assert write_elapsed < 0.5, f"write waited for the slow backup read: {write_elapsed:.3f}s"
        assert eng.read_block(0) == (payload, "disk")
        assert eng.store.block_meta(0)["source"] == "write"

        # Let the slow backup read finish; it must be discarded.
        deadline = time.time() + 5
        while time.time() < deadline and eng.backfill_status()["active"]:
            time.sleep(0.01)
        assert eng.read_block(0) == (payload, "disk")
        meta = eng.store.block_meta(0)
        assert meta["source"] == "write"
        assert meta["generation"] == 1, "late backfill overwrote a client write"
        assert eng.store.count_landed() == 8
    finally:
        eng.close()


def test_write_during_slow_backfill_lands_all_other_blocks(tmp_path):
    settings = _settings(tmp_path, 16)
    eng = RestoreEngine(settings)
    try:
        eng.apply_faults(block_delays={3: 0.8})
        eng.start_backfill()
        deadline = time.time() + 5
        while time.time() < deadline and 3 not in eng.backfill_status()["inflight_blocks"]:
            time.sleep(0.005)
        # While block 3 is stuck reading, write several other blocks and read
        # them back from the disk.
        payloads = {}
        for b in (4, 5, 6):
            data = bytes([200 + b]) * BLOCK
            payloads[b] = data
            eng.write_block(b, data)
            assert eng.read_block(b) == (data, "disk")
        # Reads of still-missing blocks continue to be served by the backup
        # even while the backfill worker is busy.
        deadline = time.time() + 5
        while time.time() < deadline and eng.backfill_status()["active"]:
            time.sleep(0.01)
        for b, data in payloads.items():
            assert eng.read_block(b) == (data, "disk")
        assert eng.store.count_landed() == 16
    finally:
        eng.close()


def test_many_writers_hammer_blocks_during_backfill(tmp_path):
    """Stress: clients write blocks while backfill races against them."""

    settings = _settings(tmp_path, 64)
    eng = RestoreEngine(settings)
    try:
        eng.apply_faults(default_delay_seconds=0.002, block_delays={10: 0.3, 11: 0.3})
        eng.start_backfill()
        written: dict[int, bytes] = {}
        lock = threading.Lock()

        def writer(start: int) -> None:
            for b in range(start, 64, 4):
                data = bytes([(b * 7) % 256]) * BLOCK
                eng.write_block(b, data)
                with lock:
                    written[b] = data

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        deadline = time.time() + 10
        while time.time() < deadline and eng.backfill_status()["active"]:
            time.sleep(0.01)
        assert eng.store.count_landed() == 64
        for b, data in written.items():
            assert eng.read_block(b) == (data, "disk"), f"block {b} was clobbered"
    finally:
        eng.close()


def test_backfill_paused_while_backup_offline_then_writes_land(tmp_path):
    settings = _settings(tmp_path, 8)
    eng = RestoreEngine(settings)
    try:
        eng.apply_faults(offline=True)
        eng.start_backfill()
        deadline = time.time() + 5
        while time.time() < deadline:
            if eng.backfill_status()["state"] == "waiting_for_backup":
                break
            time.sleep(0.01)
        assert eng.backfill_status()["state"] == "waiting_for_backup"
        with pytest.raises(Exception) as err:
            eng.read_block(2)
        assert "backup is unavailable" in str(err.value)
        eng.write_block(2, b"W" * BLOCK)
        assert eng.read_block(2) == (b"W" * BLOCK, "disk")
        # Reads of missing blocks fail; writes keep landing.
        eng.write_block(3, b"V" * BLOCK)
        with pytest.raises(Exception):
            eng.read_block(4)
        # Backup comes back: the worker resumes without a manual restart.
        eng.apply_faults(offline=False)
        deadline = time.time() + 5
        while time.time() < deadline and eng.store.count_landed() < 8:
            time.sleep(0.01)
        assert eng.store.count_landed() == 8
        assert eng.read_block(2) == (b"W" * BLOCK, "disk")
        assert eng.read_block(3) == (b"V" * BLOCK, "disk")
    finally:
        eng.close()

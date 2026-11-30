from __future__ import annotations

import os
import time

import pytest

from app.config import Settings, parse_block_delays
from app.engine import RestoreEngine
from app.errors import BackupUnavailable, BlockOutOfRange, ConfigurationError


BLOCK = 4096


def make_image(path: str, blocks: int, seed: int = 1) -> bytes:
    data = b"".join(bytes([(seed + i) % 256]) * BLOCK for i in range(blocks))
    with open(path, "wb") as fh:
        fh.write(data)
    return data


def make_settings(tmp_path, blocks: int = 8, **overrides) -> Settings:
    backup = tmp_path / "backup.img"
    if not backup.exists():
        make_image(str(backup), blocks)
    kwargs = dict(
        state_dir=tmp_path,
        disk_path=tmp_path / "disk.img",
        db_path=tmp_path / "state.db",
        backup_path=backup,
        fsync=False,
    )
    kwargs.update(overrides)
    return Settings(**kwargs)


@pytest.fixture()
def engine(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    yield eng
    eng.close()


def test_block_delay_parser():
    assert parse_block_delays("8:4.0,12:0.5") == {8: 4.0, 12: 0.5}
    assert parse_block_delays(None) == {}
    with pytest.raises(ValueError):
        parse_block_delays("oops")


def test_geometry_and_sparse_disk(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    try:
        assert eng.total_blocks == 8
        assert os.path.getsize(tmp_path / "disk.img") == 8 * BLOCK
        assert eng.store.count_landed() == 0
        assert eng.read_block(0) == (b"\x01" * BLOCK, "backup")
        with pytest.raises(BlockOutOfRange):
            eng.read_block(8)
        with pytest.raises(BlockOutOfRange):
            eng.read_block(-1)
    finally:
        eng.close()


def test_write_then_read_from_disk_and_persists(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    payload = b"W" * BLOCK
    eng.write_block(3, payload)
    assert eng.store.is_landed(3)
    assert eng.read_block(3) == (payload, "disk")
    # A write of all zeroes is still a landed block: the backup value must not
    # resurface on a later read.
    eng.write_block(4, b"\x00" * BLOCK)
    assert eng.read_block(4) == (b"\x00" * BLOCK, "disk")
    eng.close()

    eng2 = RestoreEngine(make_settings(tmp_path, 8))
    try:
        assert eng2.read_block(3) == (payload, "disk")
        assert eng2.read_block(4) == (b"\x00" * BLOCK, "disk")
    finally:
        eng2.close()


def test_block_size_validation(engine):
    with pytest.raises(ValueError):
        engine.write_block(0, b"short")
    with pytest.raises(ValueError):
        engine.write_block(0, b"x" * (BLOCK + 1))


def test_backup_offline_reads_fail_writes_succeed(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    try:
        os.unlink(tmp_path / "backup.img")
        with pytest.raises(BackupUnavailable):
            eng.read_block(0)
        payload = b"Z" * BLOCK
        eng.write_block(0, payload)
        assert eng.read_block(0) == (payload, "disk")
    finally:
        eng.close()


def test_backup_size_mismatch_is_unavailable(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    try:
        with open(tmp_path / "backup.img", "r+b") as fh:
            fh.truncate(4 * BLOCK)
        with pytest.raises(BackupUnavailable):
            eng.read_block(7)
        assert eng.status()["backup"]["available"] is False
    finally:
        eng.close()


def test_backfill_fills_all_blocks(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    try:
        eng.start_backfill()
        deadline = time.time() + 5
        while time.time() < deadline and eng.backfill_status()["active"]:
            time.sleep(0.01)
        status = eng.backfill_status()
        assert status["landed_blocks"] == 8
        assert status["state"] == "completed"
        # Everything now comes from the disk.
        assert eng.read_block(5) == (b"\x06" * BLOCK, "disk")
    finally:
        eng.close()


def test_backfill_pauses_when_backup_vanishes_and_resumes(tmp_path):
    settings = make_settings(tmp_path, 8, backfill_retry_seconds=0.05)
    eng = RestoreEngine(settings)
    try:
        eng.write_block(0, b"A" * BLOCK)
        os.rename(tmp_path / "backup.img", tmp_path / "backup.hidden")
        eng.start_backfill()
        time.sleep(0.2)
        status = eng.backfill_status()
        assert status["state"] == "waiting_for_backup"
        # Writes still work while the backup is offline.
        eng.write_block(1, b"B" * BLOCK)
        assert eng.read_block(1)[0] == b"B" * BLOCK
        # Make the backup readable again; the worker retries by itself.
        os.rename(tmp_path / "backup.hidden", tmp_path / "backup.img")
        deadline = time.time() + 5
        while time.time() < deadline and eng.backfill_status()["landed_blocks"] < 8:
            time.sleep(0.02)
        assert eng.backfill_status()["landed_blocks"] == 8
        assert eng.read_block(0)[0] == b"A" * BLOCK
    finally:
        eng.close()


def test_restart_resumes_from_progress_and_works_without_backup(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8, backfill_retry_seconds=0.05))
    try:
        eng.write_block(0, b"0" * BLOCK)
        eng.write_block(1, b"1" * BLOCK)
    finally:
        eng.close()

    backup = tmp_path / "backup.img"
    backup.rename(tmp_path / "backup.hidden")
    # Build settings directly: make_settings() would recreate the backup.
    eng2 = RestoreEngine(
        Settings(
            state_dir=tmp_path,
            disk_path=tmp_path / "disk.img",
            db_path=tmp_path / "state.db",
            backup_path=backup,
            fsync=False,
        )
    )
    try:
        assert eng2.store.count_landed() == 2
        # Backup gone, but the disk geometry is recovered from the disk itself.
        assert eng2.status()["backup"]["available"] is False
        assert eng2.read_block(0) == (b"0" * BLOCK, "disk")
        eng2.start_backfill()
        time.sleep(0.15)
        assert eng2.backfill_status()["state"] == "waiting_for_backup"
    finally:
        eng2.close()

    (tmp_path / "backup.hidden").rename(backup)
    eng3 = RestoreEngine(make_settings(tmp_path, 8))
    try:
        eng3.start_backfill()
        deadline = time.time() + 5
        while time.time() < deadline and eng3.backfill_status()["landed_blocks"] < 8:
            time.sleep(0.02)
        assert eng3.backfill_status()["landed_blocks"] == 8
    finally:
        eng3.close()

    # Fully landed: remove backup and reboot.
    backup.unlink()
    eng4 = RestoreEngine(
        Settings(
            state_dir=tmp_path,
            disk_path=tmp_path / "disk.img",
            db_path=tmp_path / "state.db",
            backup_path=backup,
            fsync=False,
        )
    )
    try:
        for i in range(8):
            data, source = eng4.read_block(i)
            assert source == "disk"
            assert len(data) == BLOCK
        eng4.write_block(2, b"new!" * 1024)
        assert eng4.read_block(2)[0] == b"new!" * 1024
    finally:
        eng4.close()


def test_auto_resume_on_startup(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    eng.close()
    eng2 = RestoreEngine(make_settings(tmp_path, 8))
    try:
        eng2.resume_if_needed()
        deadline = time.time() + 5
        while time.time() < deadline and eng2.backfill_status()["landed_blocks"] < 8:
            time.sleep(0.02)
        assert eng2.backfill_status()["landed_blocks"] == 8
    finally:
        eng2.close()


def test_no_size_available_is_configuration_error(tmp_path):
    with pytest.raises(ConfigurationError):
        RestoreEngine(
            Settings(
                state_dir=tmp_path,
                disk_path=tmp_path / "disk.img",
                db_path=tmp_path / "state.db",
                backup_path=tmp_path / "backup.img",
                fsync=False,
            )
        )


def test_disk_size_change_is_refused(tmp_path):
    eng = RestoreEngine(make_settings(tmp_path, 8))
    eng.close()
    # A database created for 8 blocks must not be used for a different size.
    with pytest.raises(ConfigurationError, match="disk size changed"):
        RestoreEngine(make_settings(tmp_path, 16, disk_size_bytes=16 * BLOCK))


def test_close_then_use_raises(tmp_path):
    from app.errors import RestorationError

    eng = RestoreEngine(make_settings(tmp_path, 8))
    eng.read_block(0)
    eng.close()
    with pytest.raises(RestorationError, match="shutting down"):
        eng.read_block(0)

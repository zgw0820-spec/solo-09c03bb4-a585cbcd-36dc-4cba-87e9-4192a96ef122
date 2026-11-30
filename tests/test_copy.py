"""In-range copy: whole-block copies inside the restore disk.

Covers the contract added for the pre-partition boot-data copy:

* source must be landed, otherwise the request is refused with the missing
  block numbers and the target is byte-for-byte untouched;
* overlap works from a snapshot, so every target block gets the pre-copy
  source bytes even when the ranges overlap;
* a client write overlapping either range happens entirely before or
  entirely after the copy;
* an in-flight backfill must not clobber copied blocks;
* target bytes and landing records commit as one unit, and an uncommitted
  copy is reverted at restart.
"""

from __future__ import annotations

import threading
import time

import pytest

from app.config import Settings
from app.engine import MAX_COPY_BLOCKS, RestoreEngine
from app.errors import CopySourceNotLanded

BLOCK = 4096


def _backup_image(path, blocks, seed=1):
    with open(path, "wb") as fh:
        for i in range(blocks):
            fh.write(bytes([(seed + i) % 256]) * BLOCK)


def _settings(tmp_path, blocks=16, **overrides):
    backup = tmp_path / "backup.img"
    if not backup.exists():
        _backup_image(backup, blocks)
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
    return Settings(**kwargs)


def _fill_all(eng):
    eng.start_backfill()
    deadline = time.time() + 10
    while time.time() < deadline and eng.backfill_status()["active"]:
        time.sleep(0.01)
    assert eng.store.count_landed() == eng.total_blocks


@pytest.fixture()
def filled(tmp_path):
    eng = RestoreEngine(_settings(tmp_path, 16))
    try:
        _fill_all(eng)
        yield eng, tmp_path
    finally:
        eng.close()


# -- missing source blocks ----------------------------------------------
def test_copy_refused_when_source_not_landed_and_target_untouched(tmp_path):
    eng = RestoreEngine(_settings(tmp_path, 16))
    try:
        # Land block 4 only; the source range 4..6 has 5 and 6 missing.
        eng.write_block(4, b"S" * BLOCK)
        # Land the target blocks with distinctive bytes.
        eng.write_block(8, b"T" * BLOCK)
        eng.write_block(9, b"T" * BLOCK)
        eng.write_block(10, b"T" * BLOCK)
        before = [eng.disk.read_block(b) for b in (8, 9, 10)]

        with pytest.raises(CopySourceNotLanded) as err:
            eng.copy_range(4, 8, 3)
        assert err.value.missing_blocks == [5, 6]

        after = [eng.disk.read_block(b) for b in (8, 9, 10)]
        assert after == before
        for b in (8, 9, 10):
            assert eng.store.is_landed(b)
        # No landed row was added or moved for blocks 5/6 either.
        assert not eng.store.is_landed(5) and not eng.store.is_landed(6)
    finally:
        eng.close()


def test_copy_refused_when_source_is_sparse_but_disk_reads_zero(tmp_path):
    """A non-landed block must not be copied just because pread returns zeroes."""

    eng = RestoreEngine(_settings(tmp_path, 8))
    try:
        with pytest.raises(CopySourceNotLanded) as err:
            eng.copy_range(1, 4, 2)
        assert err.value.missing_blocks == [1, 2]
        assert eng.store.count_landed() == 0
        assert eng.store.read_copy_intent() is None
    finally:
        eng.close()


# -- parameter validation ------------------------------------------------
def test_copy_validation(filled):
    eng, _ = filled
    with pytest.raises(ValueError):
        eng.copy_range(0, 0, 0)
    with pytest.raises(ValueError):
        eng.copy_range(0, 0, MAX_COPY_BLOCKS + 1)
    from app.errors import BlockOutOfRange

    with pytest.raises(BlockOutOfRange):
        eng.copy_range(12, 0, 5)  # source range runs off the end
    with pytest.raises(BlockOutOfRange):
        eng.copy_range(0, 12, 5)  # target range runs off the end
    with pytest.raises(BlockOutOfRange):
        eng.copy_range(-1, 0, 1)


def test_copy_max_32_blocks(filled):
    eng, _ = filled
    # 16-block disk; a 32-block copy is rejected by range, not just the cap.
    result = eng.copy_range(0, 0, 16)
    assert result["count"] == 16
    with pytest.raises(ValueError, match="limit"):
        eng.copy_range(0, 0, 33)


# -- basic copy & overlap ------------------------------------------------
def test_copy_disjoint_lands_target_with_new_bytes(filled):
    eng, _ = filled
    eng.write_block(2, b"A" * BLOCK)
    eng.write_block(3, b"B" * BLOCK)
    result = eng.copy_range(2, 10, 2)
    assert result["target_block"] == 10 and result["source_block"] == 2
    assert eng.read_block(10) == (b"A" * BLOCK, "disk")
    assert eng.read_block(11) == (b"B" * BLOCK, "disk")
    assert eng.store.block_meta(10)["source"] == "copy"


def test_overlap_copy_uses_pre_copy_snapshot(filled):
    eng, _ = filled
    eng.write_block(5, b"0" * BLOCK)
    eng.write_block(6, b"1" * BLOCK)
    eng.write_block(7, b"2" * BLOCK)
    eng.write_block(8, b"3" * BLOCK)
    before = [eng.disk.read_block(b) for b in (5, 6, 7, 8)]

    # dst overlaps src: 5,6,7 -> 6,7,8.  A naive forward copy would cascade.
    eng.copy_range(5, 6, 3)
    after = [eng.disk.read_block(b) for b in (5, 6, 7, 8)]
    assert after == [before[0], before[0], before[1], before[2]]
    assert after[0] == before[0], "overlap must not erase the source's first block"


def test_overlap_copy_backwards(filled):
    eng, _ = filled
    for i, b in enumerate((6, 7, 8, 9)):
        eng.write_block(b, bytes([0x40 + i]) * BLOCK)
    before = [eng.disk.read_block(b) for b in (6, 7, 8, 9)]
    # src 7,8,9 -> dst 6,7,8 (source moves backwards over the target).
    eng.copy_range(7, 6, 3)
    assert eng.read_block(6)[0] == before[1]
    assert eng.read_block(7)[0] == before[2]
    assert eng.read_block(8)[0] == before[3]
    assert eng.read_block(9)[0] == before[3]


def test_self_copy_is_a_noop(filled):
    eng, _ = filled
    payload = b"self" * 1024
    eng.write_block(4, payload)
    eng.copy_range(4, 4, 1)
    assert eng.read_block(4) == (payload, "disk")


# -- concurrency ---------------------------------------------------------
def test_overlapping_write_waits_for_whole_copy(tmp_path):
    """A desktop write to a target block is strictly before or after the copy."""

    eng = RestoreEngine(_settings(tmp_path, 16))
    try:
        for b in range(0, 8):
            eng.write_block(b, bytes([b + 1]) * BLOCK)
        _fill_all(eng)

        started = threading.Event()
        release = threading.Event()
        original = eng.disk.read_block
        first_read = {"done": False}

        def gated_read(block_index):
            if not first_read["done"]:
                first_read["done"] = True
                started.set()
                release.wait(5)
            return original(block_index)

        eng.disk.read_block = gated_read  # type: ignore[method-assign]

        copy_result = {}

        def do_copy():
            copy_result["value"] = eng.copy_range(0, 4, 4)  # writes 4..7

        copier = threading.Thread(target=do_copy)
        copier.start()
        assert started.wait(5), "copy never reached the snapshot step"

        write_started = threading.Event()
        write_done = threading.Event()

        def do_write():
            write_started.set()
            eng.write_block(6, b"W" * BLOCK)
            write_done.set()

        writer = threading.Thread(target=do_write)
        writer.start()
        assert write_started.wait(5)
        # The copy holds the target stripe locks while it snapshots: the
        # write cannot have landed yet.
        time.sleep(0.2)
        assert not write_done.is_set(), "client write interleaved with the copy"

        release.set()
        copier.join(5)
        writer.join(5)
        assert not copier.is_alive() and not writer.is_alive()
        assert "value" in copy_result
        # The write happened after the copy, so it wins.
        assert eng.read_block(6) == (b"W" * BLOCK, "disk")
        # Untouched target blocks still hold the copied bytes.
        assert eng.read_block(4) == (bytes([1]) * BLOCK, "disk")
        assert eng.read_block(5) == (bytes([2]) * BLOCK, "disk")
        assert eng.read_block(7) == (bytes([4]) * BLOCK, "disk")
    finally:
        eng.disk.read_block = original  # type: ignore[method-assign]
        eng.close()


def test_backfill_late_read_does_not_clobber_target(tmp_path):
    """Backfill claims a target block, then a copy overwrites it; late data loses."""

    eng = RestoreEngine(_settings(tmp_path, 8))
    try:
        eng.write_block(0, b"S" * BLOCK)
        eng.write_block(1, b"S" * BLOCK)
        eng.apply_faults(block_delays={5: 1.0})
        eng.start_backfill()
        deadline = time.time() + 5
        while time.time() < deadline and 5 not in eng.backfill_status()["inflight_blocks"]:
            time.sleep(0.005)
        assert 5 in eng.backfill_status()["inflight_blocks"]

        eng.copy_range(0, 4, 2)  # writes 4 and 5 while 5's backup read is slow
        assert eng.read_block(5) == (b"S" * BLOCK, "disk")

        deadline = time.time() + 5
        while time.time() < deadline and eng.backfill_status()["active"]:
            time.sleep(0.01)
        # The late backup bytes for block 5 must have been discarded.
        assert eng.read_block(5) == (b"S" * BLOCK, "disk")
        assert eng.store.block_meta(5)["source"] == "copy"
        assert eng.store.block_meta(5)["generation"] == 1
    finally:
        eng.close()


def test_concurrent_copies_are_serialised_and_consistent(tmp_path):
    eng = RestoreEngine(_settings(tmp_path, 64))
    try:
        for b in range(32):
            eng.write_block(b, bytes([b + 1]) * BLOCK)
        _fill_all(eng)
        errors = []

        def copier(src, dst):
            try:
                for _ in range(5):
                    eng.copy_range(src, dst, 8)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [
            threading.Thread(target=copier, args=(0, 32)),
            threading.Thread(target=copier, args=(8, 40)),
            threading.Thread(target=copier, args=(16, 48)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        assert not errors
        # Every copied block must hold one of the source payloads, never a mix.
        allowed = {bytes([b + 1]) * BLOCK for b in range(24)}
        for b in range(32, 56):
            assert eng.disk.read_block(b) in allowed, f"block {b} was torn"
    finally:
        eng.close()


# -- durability ----------------------------------------------------------
def test_committed_copy_survives_restart(tmp_path):
    eng = RestoreEngine(_settings(tmp_path, 8))
    try:
        _fill_all(eng)
        eng.write_block(1, b"C" * BLOCK)
        eng.copy_range(1, 6, 1)
    finally:
        eng.close()
    eng2 = RestoreEngine(_settings(tmp_path, 8))
    try:
        assert eng2.read_block(6) == (b"C" * BLOCK, "disk")
        assert eng2.store.block_meta(6)["source"] == "copy"
        assert eng2.store.read_copy_intent() is None
    finally:
        eng2.close()


def test_uncommitted_copy_is_reverted_at_next_start(tmp_path):
    """Simulate a crash after the target bytes were written, before the commit."""

    settings = _settings(tmp_path, 8)
    eng = RestoreEngine(settings)
    try:
        _fill_all(eng)
        eng.write_block(2, b"OLD" * 1365 + b"O")  # 4096 bytes
        eng.write_block(3, b"OLD" * 1365 + b"O")
        old2 = eng.disk.read_block(2)
        old3 = eng.disk.read_block(3)

        # Persist the intent exactly as copy_range does, write the new target
        # bytes, then "crash" without committing the landed rows.
        intent = eng._write_copy_intent(0, 2, [2, 3], 2)
        eng.disk.write_blocks(2, b"NEW" * 682 + b"NE" + b"NEW" * 682 + b"NE")
        assert eng.disk.read_block(2) != old2
    finally:
        # Close without letting copy_range clean up: the intent remains.
        eng.close()

    eng2 = RestoreEngine(settings)
    try:
        assert eng2.store.read_copy_intent() is None, "intent was not cleared"
        assert eng2.disk.read_block(2) == old2
        assert eng2.disk.read_block(3) == old3
        assert eng2.read_block(2) == (old2, "disk")
        assert eng2.store.is_landed(2) and eng2.store.is_landed(3)
        _ = intent
    finally:
        eng2.close()


def test_crash_before_intent_touches_nothing(tmp_path):
    """No intent and no writes: startup is a no-op."""

    eng = RestoreEngine(_settings(tmp_path, 8))
    eng.close()
    eng2 = RestoreEngine(_settings(tmp_path, 8))
    try:
        assert eng2.store.count_landed() == 0
        assert eng2.store.read_copy_intent() is None
    finally:
        eng2.close()


def test_rollback_after_commit_failure_restores_target(tmp_path, monkeypatch):
    eng = RestoreEngine(_settings(tmp_path, 8))
    try:
        _fill_all(eng)
        eng.write_block(4, b"K" * BLOCK)
        old = eng.disk.read_block(4)

        real_begin = eng.store.begin_immediate
        calls = {"n": 0}

        def failing_begin():
            calls["n"] += 1
            if calls["n"] == 1:
                # Fail the copy's commit, not the rollback's own transaction.
                raise RuntimeError("simulated commit failure")
            real_begin()

        monkeypatch.setattr(eng.store, "begin_immediate", failing_begin)
        with pytest.raises(RuntimeError, match="simulated"):
            eng.copy_range(0, 4, 1)
        monkeypatch.setattr(eng.store, "begin_immediate", real_begin)

        assert calls["n"] == 2, "the failed copy did not attempt a rollback"
        assert eng.disk.read_block(4) == old
        assert eng.read_block(4) == (old, "disk")
        assert eng.store.read_copy_intent() is None
        # Block 4 was landed by the write before the copy; reverting restores
        # its bytes and must not rewrite its landing provenance.
        assert eng.store.block_meta(4)["source"] == "write"
        assert eng.store.block_meta(4)["generation"] == 2  # backfill, then write
    finally:
        eng.close()


def test_second_copy_refused_while_an_intent_is_pending(tmp_path):
    """A lingering intent (failed revert / crash) blocks new copies instead of
    overwriting the only pre-image record."""

    settings = _settings(tmp_path, 8)
    eng = RestoreEngine(settings)
    try:
        _fill_all(eng)
        eng._write_copy_intent(0, 2, [2, 3], 2)
        from app.errors import RestorationError

        with pytest.raises(RestorationError, match="pending recovery"):
            eng.copy_range(0, 4, 1)
        # Close without reverting; the next start must clear it.
    finally:
        eng.close()

    eng2 = RestoreEngine(settings)
    try:
        assert eng2.store.read_copy_intent() is None
        # Copying works again after recovery.
        assert eng2.copy_range(0, 4, 1)["count"] == 1
    finally:
        eng2.close()


def test_corrupt_intent_refuses_to_start(tmp_path):
    from app.errors import ConfigurationError

    settings = _settings(tmp_path, 8)
    eng = RestoreEngine(settings)
    eng.store.set_meta("copy_intent", "{not json")
    eng.close()
    with pytest.raises(ConfigurationError, match="copy intent is corrupt"):
        RestoreEngine(settings)

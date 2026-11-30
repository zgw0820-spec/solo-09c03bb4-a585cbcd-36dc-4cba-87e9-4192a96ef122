"""Restoration engine: the rules that make the restore disk usable early.

Concurrency contract
--------------------
A backfill of block *b* consists of three steps:

1. Claim *b* under the state lock (only one backfill may be in flight for *b*).
2. Read *b* from the backup **without holding any block lock**.  This is the
   slow step when the backup is degraded.
3. Under *b*'s stripe lock, re-validate the claim.  If a client write landed
   *b* in the meantime, the claim has been cleared and this late backup data
   is discarded.  Otherwise the block is written and recorded as landed.

A client write takes *b*'s stripe lock, writes to the disk image, records the
block in SQLite and then invalidates any pending backfill claim for *b*.  It
never waits for a backup read, so writes always beat a slow backfill.

In-range copy
-------------
``copy_range`` copies *k* whole blocks from a source range to a destination
range inside the same restore disk.  It is **not** a block API and it does not
touch the backup: the source must already be landed, otherwise the copy is
refused with the missing block numbers and the target is left untouched
(``CopySourceNotLanded``).

All stripe locks of both ranges are taken in ascending order, the source is
validated and snapshotted in memory, and they are held until the copy commits
or reverts.  That gives the three guarantees:

* a client write overlapping the source or destination waits and happens
  strictly before or strictly after the whole copy;
* even when the ranges overlap, every destination block receives the source
  bytes as they were at the snapshot instant;
* no in-flight backfill can clobber the copied blocks (it re-checks its claim
  under the destination stripe lock, and the copy invalidated the claims).

The destination is committed as one unit: a copy-intent row is persisted,
the target blocks are written, and the landed rows are recorded and the
intent removed in a single SQLite transaction.  A crash before that commit
leaves an intent behind, and startup reverts the target range from the
pre-image carried in the intent.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone

from .backup import BackupReader
from .config import BLOCK_SIZE, Settings
from .disk import DiskImage
from .errors import (
    BackfillAlreadyRunning,
    BackfillNotRunning,
    BackupUnavailable,
    BlockOutOfRange,
    ConfigurationError,
    CopySourceNotLanded,
    RestorationError,
)
from .store import StateStore

log = logging.getLogger(__name__)

_STRIPES = 1024
_BACKFILL_BATCH = 256
# How long close() waits for the backfill worker / in-flight block I/O.
CANCEL_JOIN_SECONDS = 2.0
# Maximum number of 4 KiB blocks in one copy request.
MAX_COPY_BLOCKS = 32


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class BackfillStatus:
    state: str = "idle"  # idle | running | waiting_for_backup | cancelled | completed | failed
    started_at: str | None = None
    finished_at: str | None = None
    last_error: str | None = None
    filled_this_run: int = 0
    skipped_this_run: int = 0
    current_block: int | None = None

    def as_dict(self) -> dict:
        return {
            "state": self.state,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "last_error": self.last_error,
            "filled_this_run": self.filled_this_run,
            "skipped_this_run": self.skipped_this_run,
            "current_block": self.current_block,
        }


class RestoreEngine:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.block_size = settings.block_size
        self.fsync = settings.fsync
        self.size_bytes = 0
        self.total_blocks = 0
        self.store: StateStore | None = None
        self.disk: DiskImage | None = None
        self.backup: BackupReader | None = None
        self._init_resources()

    def _init_resources(self) -> None:
        """Open (or reopen) all resources.

        Kept separate from ``__init__`` so a partially opened engine can be
        closed and rebuilt without leaking a disk fd or SQLite connection.
        """

        settings = self.settings
        self.size_bytes = self._resolve_disk_size(settings)
        if self.size_bytes % self.block_size != 0:
            raise ConfigurationError(
                f"disk size {self.size_bytes} is not a multiple of {self.block_size}"
            )
        self.total_blocks = self.size_bytes // self.block_size

        store = StateStore(settings.db_path)
        try:
            recorded = store.get_meta("disk_size_bytes")
            if recorded is not None and int(recorded) != self.size_bytes:
                raise ConfigurationError(
                    f"disk size changed: database records {recorded} bytes, "
                    f"resolved {self.size_bytes} bytes"
                )
            store.set_meta("disk_size_bytes", str(self.size_bytes))
            store.set_meta("block_size", str(self.block_size))
            disk = DiskImage(
                str(settings.disk_path), self.block_size, self.size_bytes, fsync=self.fsync
            )
        except BaseException:
            store.close()
            raise

        self.store = store
        self.disk = disk
        self.backup = BackupReader(
            str(settings.backup_path),
            self.block_size,
            self.size_bytes,
            base_delay_seconds=settings.backup_read_delay_ms / 1000.0,
            block_delays=settings.slow_backup_blocks,
        )

        self._state_lock = threading.RLock()
        self._stripes = [threading.Lock() for _ in range(_STRIPES)]
        self._claims: dict[int, int] = {}
        self._claim_seq = 0
        self._backfill_status = BackfillStatus()
        self._worker: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._closed = False
        # Tracks block I/O that is currently touching the disk/store, so
        # close() can drain it before releasing resources.
        self._io_cond = threading.Condition(self._state_lock)
        self._active_io = 0
        # Serialises copy_range calls with respect to each other.  Block
        # writes/backfill do not take this lock: they are excluded by the
        # per-stripe locks instead.
        self._copy_lock = threading.Lock()
        self._recover_unfinished_copy()

    # -- crash recovery for an unfinished copy ----------------------------
    def _recover_unfinished_copy(self) -> dict | None:
        """Revert a copy whose commit transaction never landed.

        The intent (with a pre-image of the target blocks that were landed
        before the copy) is committed *before* the first destination byte, so
        it is present exactly when the copy never committed as a whole.  The
        target range is put back to its pre-copy bytes and the intent is
        dropped.  A crash before the intent existed changed nothing; a crash
        after the commit left no intent.
        """

        intent = self.store.read_copy_intent()
        if intent is None:
            return None
        start = int(intent["dst_block"])
        count = int(intent["count"])
        log.warning(
            "reverting a copy that did not commit: target blocks %s..%s",
            start,
            start + count - 1,
        )
        with self._tracked_io():
            with self._locked_blocks(list(range(start, start + count))):
                self._revert_copy(intent)
        return intent

    # -- sizing -----------------------------------------------------------
    @staticmethod
    def _resolve_disk_size(settings: Settings) -> int:
        """Pick the disk length.

        Precedence: explicit config > existing restore disk > backup length.
        The existing disk takes priority over the backup so the service still
        knows the geometry after the backup has been removed (the fully
        restored case).
        """

        candidates: list[tuple[str, int]] = []
        if settings.disk_size_bytes is not None:
            candidates.append(("DISK_SIZE_BYTES", settings.disk_size_bytes))
        try:
            disk_size = os.stat(settings.disk_path).st_size
            if disk_size > 0:
                candidates.append(("restore disk", disk_size))
        except FileNotFoundError:
            pass
        try:
            backup_size = os.stat(settings.backup_path).st_size
            candidates.append(("backup image", backup_size))
        except FileNotFoundError:
            pass

        if not candidates:
            raise ConfigurationError(
                "cannot determine disk size: set DISK_SIZE_BYTES, or provide an "
                f"existing restore disk at {settings.disk_path}, or a backup at "
                f"{settings.backup_path}"
            )
        source, size = candidates[0]
        if size % BLOCK_SIZE:
            raise ConfigurationError(
                f"disk size from {source} ({size} bytes) is not a multiple of {BLOCK_SIZE}"
            )
        return size

    # -- basic accessors --------------------------------------------------
    def _check_block(self, block_id: int) -> None:
        if block_id < 0 or block_id >= self.total_blocks:
            raise BlockOutOfRange(
                f"block {block_id} out of range (disk has {self.total_blocks} blocks)"
            )

    def _stripe(self, block_id: int) -> threading.Lock:
        return self._stripes[block_id % _STRIPES]

    def _stripes_for(self, block_ids) -> list[tuple[int, threading.Lock]]:
        """Distinct stripe locks for ``block_ids``, ordered by index."""

        return sorted({b % _STRIPES: self._stripes[b % _STRIPES] for b in block_ids}.items())

    @contextmanager
    def _locked_blocks(self, block_ids):
        """Hold the stripe locks of ``block_ids`` in a deterministic order.

        Ordering by stripe index makes deadlock impossible between concurrent
        copies: two copies that share a stripe always take it in the same
        position.
        """

        ordered = [lock for _, lock in self._stripes_for(block_ids)]
        for lock in ordered:
            lock.acquire()
        try:
            yield
        finally:
            for lock in reversed(ordered):
                lock.release()

    def _ensure_open(self) -> None:
        if self._closed:
            raise RestorationError("service is shutting down")

    @contextmanager
    def _tracked_io(self):
        """Mark a block operation as touching the disk/store.

        ``close()`` waits on these so it never closes resources under a
        running operation.  The closed flag is re-checked after entering.
        """

        with self._io_cond:
            self._ensure_open()
            self._active_io += 1
        try:
            yield
        finally:
            with self._io_cond:
                self._active_io -= 1
                self._io_cond.notify_all()

    # -- reads ------------------------------------------------------------
    def read_block(self, block_id: int) -> tuple[bytes, str]:
        """Return ``(data, source)`` where source is ``disk`` or ``backup``."""

        self._check_block(block_id)
        with self._tracked_io():
            with self._stripe(block_id):
                if self.store.is_landed(block_id):
                    return self.disk.read_block(block_id), "disk"
            # Not landed: serve the backup copy.  Deliberately no lock is held
            # during the (possibly slow) backup read.
            try:
                return self.backup.read_block(block_id), "backup"
            except BackupUnavailable as exc:
                # A concurrent write may have landed the block while we were
                # reading the backup.  Honour it rather than failing the read.
                with self._stripe(block_id):
                    if self.store.is_landed(block_id):
                        return self.disk.read_block(block_id), "disk"
                raise BackupUnavailable(
                    f"block {block_id} has not landed on the restore disk and the "
                    f"backup is unavailable: {exc}"
                ) from exc

    # -- writes -----------------------------------------------------------
    def write_block(self, block_id: int, data: bytes) -> None:
        self._check_block(block_id)
        if len(data) != self.block_size:
            raise ValueError(f"block payload must be exactly {self.block_size} bytes")
        with self._tracked_io():
            with self._stripe(block_id):
                self.disk.write_block(block_id, data)
                self.store.mark_landed(block_id, "write")
                # Invalidate any backfill that is currently reading this
                # block: its data is now stale and must not overwrite this
                # write.
                with self._state_lock:
                    self._claims.pop(block_id, None)

    # -- in-range copy ----------------------------------------------------
    def copy_range(self, src_block: int, dst_block: int, count: int) -> dict:
        """Copy ``count`` whole blocks from ``src_block`` to ``dst_block``.

        Returns a summary dict.  Raises ``CopySourceNotLanded`` (with the
        missing block numbers) when any source block has not landed; nothing
        is written in that case.
        """

        self._check_copy_params(src_block, dst_block, count)
        with self._tracked_io():
            with self._copy_lock:
                src_blocks = list(range(src_block, src_block + count))
                dst_blocks = list(range(dst_block, dst_block + count))
                with self._locked_blocks(src_blocks + dst_blocks):
                    missing = [b for b in src_blocks if not self.store.is_landed(b)]
                    if missing:
                        # Nothing has been touched and no intent exists.
                        raise CopySourceNotLanded(missing)
                    # Snapshot inside the lock: every destination block
                    # receives the pre-copy bytes, including overlap regions.
                    payload = [self.disk.read_block(b) for b in src_blocks]
                    intent = self._write_copy_intent(src_block, dst_block, dst_blocks, count)
                    committed = False
                    try:
                        with self._state_lock:
                            for block_id in dst_blocks:
                                self._claims.pop(block_id, None)
                        self.disk.write_blocks(dst_block, b"".join(payload))
                        self.store.begin_immediate()
                        try:
                            for block_id in dst_blocks:
                                self.store.mark_landed(block_id, "copy")
                            self.store.clear_copy_intent()
                            self.store.commit()
                        except BaseException:
                            self.store.rollback()
                            raise
                        committed = True
                    except BaseException as exc:
                        if committed:
                            # Only reachable if something raised after COMMIT
                            # returned; the target must stay committed.
                            raise
                        log.error(
                            "copy %s->%s was not committed; leaving target as it was: %s",
                            src_block,
                            dst_block,
                            exc,
                        )
                        self._revert_copy(intent)
                        raise
        return {
            "source_block": src_block,
            "target_block": dst_block,
            "count": count,
            "copied_bytes": count * self.block_size,
            "source_blocks": [src_blocks[0], src_blocks[-1]],
            "target_blocks": [dst_blocks[0], dst_blocks[-1]],
        }

    def _write_copy_intent(
        self, src_block: int, dst_block: int, dst_blocks: list[int], count: int
    ) -> dict:
        """Persist the copy intent with a pre-image of the target range.

        Called under the target stripe locks, after the source was validated
        and snapshotted, before any target byte is written.  ``pre_image``
        holds only blocks that were landed before the copy: those are the ones
        whose disk bytes are authoritative and would be destroyed by a partial
        write.  A target block that was not landed has no authoritative disk
        bytes at all (reads go to the backup), so it needs no pre-image.
        """

        landed_before = [b for b in dst_blocks if self.store.is_landed(b)]
        with self._state_lock:
            if self.store.read_copy_intent() is not None:
                # Only possible if an earlier revert failed (a disk error) or
                # another writer left one behind.  Do not overwrite the only
                # record of the pre-image that belongs to those target bytes.
                raise RestorationError(
                    "an earlier copy is still pending recovery; restart the "
                    "service before copying again"
                )
            generation = self._claim_seq
            self._claim_seq += 1
        intent = {
            "src_block": src_block,
            "dst_block": dst_block,
            "count": count,
            "generation": generation,
            "started_at": _utcnow(),
            "pre_image": {str(b): self.disk.read_block(b).hex() for b in landed_before},
        }
        self.store.write_copy_intent(intent)
        return intent

    def _check_copy_params(self, src_block: int, dst_block: int, count: int) -> None:
        if count <= 0:
            raise ValueError("count must be at least 1 block")
        if count > MAX_COPY_BLOCKS:
            raise ValueError(
                f"count {count} exceeds the per-call limit of {MAX_COPY_BLOCKS} blocks"
            )
        self._check_block(src_block)
        self._check_block(dst_block)
        self._check_block(src_block + count - 1)
        self._check_block(dst_block + count - 1)

    def _revert_copy(self, intent: dict) -> None:
        """Put a not-committed target range back and drop the intent.

        Only blocks that were landed before the copy are rewritten from the
        pre-image.  Target blocks that were not landed before are left alone:
        their disk bytes are not authoritative and reads use the backup, so
        their pre-copy state is preserved without touching them.  The intent
        is cleared only after the reversion is durable, so a crash here just
        repeats the same reversion at the next start.
        """

        dst_block = int(intent["dst_block"])
        count = int(intent["count"])
        pre_image = {
            int(k): bytes.fromhex(v) for k, v in (intent.get("pre_image") or {}).items()
        }
        try:
            for block_id, data in pre_image.items():
                self.disk.write_block(block_id, data)
            self.store.begin_immediate()
            try:
                for block_id in pre_image:
                    # Re-land a block that was overwritten before it ever
                    # landed.  A block already landed before the copy keeps its
                    # original record: the bytes were put back, its landing
                    # provenance did not change.
                    if not self.store.is_landed(block_id):
                        self.store.mark_landed(block_id, "copy-rollback")
                self.store.clear_copy_intent()
                self.store.commit()
            except BaseException:
                self.store.rollback()
                raise
        except Exception:
            log.exception(
                "could not revert copy target %s..%s; it remains pending and "
                "will be reverted at the next start",
                dst_block,
                dst_block + count - 1,
            )

    # -- status -----------------------------------------------------------
    def status(self) -> dict:
        landed = self.store.count_landed()
        return {
            "size_bytes": self.size_bytes,
            "block_size": self.block_size,
            "total_blocks": self.total_blocks,
            "landed_blocks": landed,
            "remaining_blocks": max(0, self.total_blocks - landed),
            "fully_landed": landed >= self.total_blocks,
            "disk_path": str(self.settings.disk_path),
            "backup": self.backup.availability(),
            "backfill": self.backfill_status(),
            "faults_enabled": self.settings.enable_faults,
            "copy_max_blocks": MAX_COPY_BLOCKS,
        }

    def backfill_status(self) -> dict:
        landed = self.store.count_landed()
        with self._state_lock:
            status = self._backfill_status.as_dict()
            active = self._worker is not None and self._worker.is_alive()
            inflight = sorted(self._claims)
        status.update(
            {
                "active": active,
                "total_blocks": self.total_blocks,
                "landed_blocks": landed,
                "remaining_blocks": max(0, self.total_blocks - landed),
                "progress": (landed / self.total_blocks) if self.total_blocks else 1.0,
                "inflight_blocks": inflight,
            }
        )
        return status

    def block_meta(self, block_id: int) -> dict:
        self._check_block(block_id)
        landed = self.store.is_landed(block_id)
        return {
            "block": block_id,
            "landed": landed,
            "record": self.store.block_meta(block_id),
        }

    # -- backfill control -------------------------------------------------
    def start_backfill(self, *, restart: bool = False) -> dict:
        self._ensure_open()
        with self._state_lock:
            if self._worker is not None and self._worker.is_alive():
                raise BackfillAlreadyRunning("a backfill is already running")
            if self.store.count_landed() >= self.total_blocks and not restart:
                status = self._backfill_status
                status.state = "completed"
                status.last_error = None
                status.started_at = status.started_at or _utcnow()
                status.finished_at = _utcnow()
                return self.backfill_status()
            self._stop_event = threading.Event()
            self._backfill_status = BackfillStatus(state="running", started_at=_utcnow())
            self.store.set_meta("backfill_last_started_at", self._backfill_status.started_at)
            worker = threading.Thread(
                target=self._backfill_loop,
                args=(self._stop_event,),
                name="backfill-worker",
                daemon=True,
            )
            self._worker = worker
            worker.start()
        return self.backfill_status()

    def stop_backfill(self) -> dict:
        with self._state_lock:
            worker = self._worker
            if worker is None or not worker.is_alive():
                raise BackfillNotRunning("no backfill is running")
            self._stop_event.set()
        worker.join(timeout=10.0)
        with self._state_lock:
            if not worker.is_alive():
                if self._backfill_status.state in {"running", "waiting_for_backup"}:
                    self._backfill_status.state = "cancelled"
                    self._backfill_status.finished_at = _utcnow()
                self._worker = None
        return self.backfill_status()

    def resume_if_needed(self) -> dict | None:
        """Auto-resume after a restart from the persisted landed-block set.

        If the backup is currently unavailable the worker is still started; it
        sits in ``waiting_for_backup`` and retries, so a backup that comes back
        (or is mounted later) resumes the fill without operator action.
        """

        if not self.settings.auto_resume_backfill:
            return None
        if self.store.count_landed() >= self.total_blocks:
            return None
        if not self.backup.availability()["available"]:
            log.warning(
                "starting backfill with backup unavailable; worker will wait "
                "for the backup to become readable"
            )
        else:
            log.info("auto-resuming backfill of %s blocks", self.total_blocks)
        return self.start_backfill()

    # -- backfill worker --------------------------------------------------
    def _claim(self, block_id: int) -> int | None:
        with self._state_lock:
            if self._closed or self.store.is_landed(block_id):
                return None
            if block_id in self._claims:
                return None
            # Leave a block alone while a copy's intent is on disk: the copy
            # already checked it and is holding the destination stripe locks
            # until it commits or reverts.  Skipping only costs this pass.
            if self.store.read_copy_intent() is not None:
                return None
            self._claim_seq += 1
            self._claims[block_id] = self._claim_seq
            return self._claim_seq

    def _still_claimed(self, block_id: int, token: int) -> bool:
        with self._state_lock:
            return self._claims.get(block_id) == token

    def _release_claim(self, block_id: int, token: int) -> None:
        with self._state_lock:
            if self._claims.get(block_id) == token:
                del self._claims[block_id]

    def _backfill_one(self, block_id: int) -> str:
        """Return ``"filled"``, ``"skipped"`` or ``"stale"``."""

        token = self._claim(block_id)
        if token is None:
            return "skipped"

        try:
            # Slow step: no locks are held here.
            data = self.backup.read_block(block_id)
        except BackupUnavailable:
            self._release_claim(block_id, token)
            raise
        except BaseException:
            self._release_claim(block_id, token)
            raise

        try:
            with self._tracked_io():
                with self._stripe(block_id):
                    # A copy of a range containing this block may have started
                    # after we claimed it.  The copy holds this stripe lock for
                    # its whole commit (or revert) and invalidates the claim,
                    # so re-checking the token covers both a client write and
                    # a copy.
                    if self._closed or not self._still_claimed(block_id, token):
                        return "stale"
                    if self.store.is_landed(block_id):
                        return "skipped"
                    self.disk.write_block(block_id, data)
                    self.store.mark_landed(block_id, "backfill")
                    return "filled"
        except RestorationError:
            # Shutdown started while the slow backup read was in flight.
            return "stale"
        finally:
            self._release_claim(block_id, token)

    def _pending_blocks(self) -> list[int]:
        pending: list[int] = []
        for start in range(0, self.total_blocks, _BACKFILL_BATCH):
            end = min(start + _BACKFILL_BATCH, self.total_blocks)
            landed = self.store.landed_in_range(start, end)
            pending.extend(b for b in range(start, end) if b not in landed)
        return pending

    def _backfill_loop(self, stop_event: threading.Event) -> None:
        state = "completed"
        last_error: str | None = None
        try:
            while not stop_event.is_set():
                pending = [b for b in self._pending_blocks() if not stop_event.is_set()]
                if not pending:
                    state = "completed"
                    break
                progressed = 0
                backup_failed = False
                for block_id in pending:
                    if stop_event.is_set():
                        state = "cancelled"
                        break
                    with self._state_lock:
                        self._backfill_status.state = "running"
                        self._backfill_status.current_block = block_id
                    try:
                        outcome = self._backfill_one(block_id)
                    except BackupUnavailable as exc:
                        backup_failed = True
                        last_error = str(exc)
                        with self._state_lock:
                            self._backfill_status.state = "waiting_for_backup"
                            self._backfill_status.last_error = last_error
                        log.warning("backfill paused at block %s: %s", block_id, exc)
                        if stop_event.wait(self.settings.backfill_retry_seconds):
                            state = "cancelled"
                        break
                    if outcome == "filled":
                        progressed += 1
                        with self._state_lock:
                            self._backfill_status.filled_this_run += 1
                            self._backfill_status.last_error = None
                    elif outcome == "skipped":
                        progressed += 1
                        with self._state_lock:
                            self._backfill_status.skipped_this_run += 1

                if state == "cancelled":
                    break
                if backup_failed:
                    # Loop and re-scan; the retry wait happened above.
                    continue
                if not progressed:
                    # Every remaining block was claimed by concurrent work.
                    if stop_event.wait(max(self.settings.backfill_retry_seconds, 0.05)):
                        state = "cancelled"
                        break
        except Exception as exc:  # pragma: no cover - defensive
            log.exception("backfill worker crashed")
            state = "failed"
            last_error = str(exc)
        finally:
            # Shutdown may close the store while a slow read is still in
            # flight; recording the terminal status is best-effort.
            try:
                with self._state_lock:
                    status = self._backfill_status
                    if status.state not in {"cancelled"}:
                        status.state = state
                    status.current_block = None
                    if state == "completed":
                        status.last_error = None
                    elif last_error:
                        status.last_error = last_error
                    status.finished_at = _utcnow()
                    self.store.set_meta("backfill_last_finished_at", status.finished_at)
                    if state == "completed":
                        self.store.delete_meta("backfill_last_error")
                    elif status.last_error:
                        self.store.set_meta("backfill_last_error", status.last_error)
                    self._worker = None
            except Exception:
                log.debug("could not persist terminal backfill status", exc_info=True)
                with self._state_lock:
                    self._worker = None

    # -- fault injection --------------------------------------------------
    def apply_faults(self, **kwargs) -> dict:
        if not self.settings.enable_faults:
            raise RestorationError("fault injection is disabled (set ENABLE_FAULTS=true)")
        self.backup.apply_faults(**kwargs)
        return self.backup.fault_state()

    def fault_state(self) -> dict:
        return self.backup.fault_state()

    # -- shutdown ---------------------------------------------------------
    def close(self) -> None:
        with self._state_lock:
            self._closed = True
            self._stop_event.set()
            worker = self._worker
        if worker is not None and worker.is_alive():
            # The worker may be inside a slow backup read.  We cannot cancel
            # an os.pread, so bound the wait, then wait for it to leave the
            # critical section below.
            worker.join(timeout=CANCEL_JOIN_SECONDS)
        # Give any in-flight block I/O (which checked _closed before we set
        # it) a moment to finish before the disk and SQLite are released.
        self._drain_io(timeout=CANCEL_JOIN_SECONDS)
        if self.backup is not None:
            self.backup.apply_faults(offline=None)
        try:
            if self.disk is not None:
                self.disk.close()
        finally:
            if self.store is not None:
                self.store.close()

    def _drain_io(self, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        with self._io_cond:
            while self._active_io > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    log.warning(
                        "shutdown: %s block operation(s) still running; "
                        "closing anyway",
                        self._active_io,
                    )
                    return False
                self._io_cond.wait(remaining)
        return True


__all__ = ["RestoreEngine", "BackfillStatus"]

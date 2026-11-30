"""Read-only access to the backup RAW image.

The backup is never opened for writing.  Every read re-opens the file (with
``O_RDONLY``) so that a backup that disappears, is replaced or becomes
unreadable is detected immediately rather than serving stale data from a
cached file descriptor.
"""

from __future__ import annotations

import os
import stat
import threading
import time
from typing import Mapping

from .errors import BackupUnavailable

_UNSET = object()


class BackupReader:
    def __init__(
        self,
        path: str,
        block_size: int,
        expected_size: int,
        base_delay_seconds: float = 0.0,
        block_delays: Mapping[int, float] | None = None,
    ) -> None:
        self.path = path
        self.block_size = block_size
        self.expected_size = expected_size
        self.base_delay_seconds = max(0.0, float(base_delay_seconds))
        self.block_delays = dict(block_delays or {})
        self._lock = threading.Lock()
        # Runtime fault injection (demo / tests only).  ``None`` means "no
        # override"; these do not alter the backup file.
        self._offline_override: bool | None = None
        self._default_delay_override: float | None = None
        self._block_delay_override: dict[int, float] | None = None

    # -- fault injection --------------------------------------------------
    def apply_faults(
        self,
        *,
        offline: bool | None | object = _UNSET,
        default_delay_seconds: float | None | object = _UNSET,
        block_delays: Mapping[int, float] | None | object = _UNSET,
    ) -> None:
        with self._lock:
            if offline is not _UNSET:
                self._offline_override = None if offline is None else bool(offline)
            if default_delay_seconds is not _UNSET:
                if default_delay_seconds is None:
                    self._default_delay_override = None
                else:
                    delay = float(default_delay_seconds)  # type: ignore[arg-type]
                    if delay < 0:
                        raise ValueError("delay must be >= 0")
                    self._default_delay_override = delay
            if block_delays is not _UNSET:
                if block_delays is None:
                    self._block_delay_override = None
                else:
                    parsed = {int(k): float(v) for k, v in block_delays.items()}  # type: ignore[union-attr]
                    if any(v < 0 for v in parsed.values()):
                        raise ValueError("delays must be >= 0")
                    self._block_delay_override = parsed

    def fault_state(self) -> dict:
        with self._lock:
            overrides = {
                "offline": self._offline_override,
                "default_delay_seconds": self._default_delay_override,
                "block_delays": dict(self._block_delay_override or {}),
            }
        return {
            "configured": {
                "base_delay_seconds": self.base_delay_seconds,
                "block_delays": {str(k): v for k, v in sorted(self.block_delays.items())},
            },
            "overrides": overrides,
        }

    def _offline(self) -> tuple[bool, float]:
        with self._lock:
            offline = self._offline_override is True
            delay = self.base_delay_seconds
            if self._default_delay_override is not None:
                delay += self._default_delay_override
            return offline, delay

    def _block_delay(self, block_id: int) -> float:
        delay = self.block_delays.get(block_id, 0.0)
        with self._lock:
            if self._block_delay_override is not None:
                delay += self._block_delay_override.get(block_id, 0.0)
        return delay

    # -- availability -----------------------------------------------------
    def availability(self) -> dict:
        """Cheap (stat-only) description used by health/status endpoints."""

        offline, _ = self._offline()
        result = {
            "path": self.path,
            "expected_size": self.expected_size,
            "actual_size": None,
            "available": False,
            "error": None,
        }
        if offline:
            result["error"] = "backup marked offline by fault injection"
            return result
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            result["error"] = "backup file does not exist"
            return result
        except OSError as exc:
            result["error"] = f"backup stat failed: {exc}"
            return result
        result["actual_size"] = st.st_size
        if not stat.S_ISREG(st.st_mode):
            result["error"] = "backup path is not a regular file"
            return result
        if st.st_size != self.expected_size:
            result["error"] = (
                f"backup size mismatch: expected {self.expected_size} bytes, "
                f"found {st.st_size} bytes"
            )
            return result
        result["available"] = True
        return result

    # -- block read -------------------------------------------------------
    def read_block(self, block_id: int) -> bytes:
        """Read exactly one block or raise :class:`BackupUnavailable`."""

        if block_id < 0 or (block_id + 1) * self.block_size > self.expected_size:
            raise BackupUnavailable(f"block {block_id} is outside the backup image")

        offline, delay = self._offline()
        if offline:
            raise BackupUnavailable("backup marked offline by fault injection")

        total_delay = delay + self._block_delay(block_id)
        if total_delay > 0:
            time.sleep(total_delay)

        offset = block_id * self.block_size
        try:
            fd = os.open(self.path, os.O_RDONLY | getattr(os, "O_CLOEXEC", 0))
        except FileNotFoundError:
            raise BackupUnavailable(f"backup file does not exist: {self.path}") from None
        except OSError as exc:
            raise BackupUnavailable(f"backup cannot be opened read-only: {exc}") from None
        try:
            size = os.fstat(fd).st_size
            if size != self.expected_size:
                raise BackupUnavailable(
                    f"backup size mismatch: expected {self.expected_size} bytes, "
                    f"found {size} bytes"
                )
            data = b""
            while len(data) < self.block_size:
                chunk = os.pread(fd, self.block_size - len(data), offset + len(data))
                if not chunk:
                    raise BackupUnavailable(
                        f"short read from backup at block {block_id}: "
                        f"got {len(data)} of {self.block_size} bytes"
                    )
                data += chunk
            return data
        except OSError as exc:
            raise BackupUnavailable(f"backup read failed: {exc}") from None
        finally:
            os.close(fd)

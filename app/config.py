"""Runtime configuration for the restoration disk service.

The service deliberately keeps a single 4 KiB block size.  A restore disk is
exposed block-by-block; variable-sized I/O would make the "is this block
landed?" question ambiguous.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

BLOCK_SIZE = 4096


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    if value is None or value == "":
        return default
    return value


def _env_bool(name: str, default: bool) -> bool:
    value = _env(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int | None) -> int | None:
    value = _env(name)
    if value is None:
        return default
    return int(value, 10)


def _env_float(name: str, default: float) -> float:
    value = _env(name)
    if value is None:
        return default
    return float(value)


def parse_block_delays(raw: str | None) -> dict[int, float]:
    """Parse ``"8:4.0,12:0.5"`` into ``{8: 4.0, 12: 0.5}`` (seconds).

    This is a fault-injection knob used by the demo/tests to make a backup
    read slow.  It is intentionally explicit per block so a normal read path
    is never slowed down by accident.
    """

    delays: dict[int, float] = {}
    if not raw:
        return delays
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if ":" not in item:
            raise ValueError(f"invalid FAULT_SLOW_BACKUP_BLOCKS entry: {item!r}")
        block_text, delay_text = item.split(":", 1)
        block = int(block_text, 10)
        delay = float(delay_text)
        if block < 0 or delay < 0:
            raise ValueError(f"invalid FAULT_SLOW_BACKUP_BLOCKS entry: {item!r}")
        delays[block] = delay
    return delays


@dataclass
class Settings:
    """Service settings.

    Paths may be supplied directly (tests) or derived from ``STATE_DIR``
    (Docker Compose sets the individual paths, but the defaults are useful
    for local runs as well).
    """

    state_dir: Path
    disk_path: Path | None = None
    db_path: Path | None = None
    backup_path: Path | None = None
    disk_size_bytes: int | None = None
    backup_read_delay_ms: int = 0
    slow_backup_blocks: dict[int, float] = field(default_factory=dict)
    backfill_retry_seconds: float = 1.0
    auto_resume_backfill: bool = True
    enable_faults: bool = False
    fsync: bool = True
    block_size: int = BLOCK_SIZE

    def __post_init__(self) -> None:
        self.state_dir = Path(self.state_dir)
        self.disk_path = Path(self.disk_path) if self.disk_path else self.state_dir / "disk.img"
        self.db_path = Path(self.db_path) if self.db_path else self.state_dir / "state.db"
        self.backup_path = Path(self.backup_path) if self.backup_path else self.state_dir / "backup.img"
        if self.block_size != BLOCK_SIZE:
            raise ValueError(f"block size is fixed at {BLOCK_SIZE} bytes")
        if self.disk_size_bytes is not None and self.disk_size_bytes <= 0:
            raise ValueError("DISK_SIZE_BYTES must be positive")
        if self.backfill_retry_seconds < 0:
            raise ValueError("BACKFILL_RETRY_SECONDS must be >= 0")
        self.state_dir.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls) -> "Settings":
        state_dir = Path(_env("STATE_DIR", "/data") or "/data")
        return cls(
            state_dir=state_dir,
            disk_path=Path(_env("DISK_PATH", str(state_dir / "disk.img")) or ""),
            db_path=Path(_env("DB_PATH", str(state_dir / "state.db")) or ""),
            backup_path=Path(_env("BACKUP_PATH", str(state_dir / "backup.img")) or ""),
            disk_size_bytes=_env_int("DISK_SIZE_BYTES", None),
            backup_read_delay_ms=_env_int("FAULT_BACKUP_READ_DELAY_MS", 0) or 0,
            slow_backup_blocks=parse_block_delays(_env("FAULT_SLOW_BACKUP_BLOCKS")),
            backfill_retry_seconds=_env_float("BACKFILL_RETRY_SECONDS", 1.0),
            auto_resume_backfill=_env_bool("BACKFILL_AUTO_RESUME", True),
            enable_faults=_env_bool("ENABLE_FAULTS", False),
            fsync=_env_bool("FSYNC", True),
        )

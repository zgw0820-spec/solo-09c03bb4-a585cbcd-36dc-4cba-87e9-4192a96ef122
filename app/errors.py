"""Domain errors mapped to HTTP responses by the API layer."""

from __future__ import annotations


class RestorationError(Exception):
    """Base class for expected, operator-facing errors."""


class ConfigurationError(RestorationError):
    """The configured disk/backup/database files are inconsistent."""


class BlockOutOfRange(RestorationError):
    """A block index outside the disk was requested."""


class BackupUnavailable(RestorationError):
    """The read-only backup image cannot currently supply a block.

    This includes a missing file, a permission error, a short read or a backup
    whose size no longer matches the disk.  It is deliberately recoverable:
    callers may retry and the block may instead be satisfied by a local write.
    """


class CopySourceNotLanded(RestorationError):
    """One or more blocks in a copy's source range are not on the disk yet.

    The whole copy is refused and the target range is left untouched.  The
    missing block numbers are carried so the caller can wait for the backfill
    (or write them) and retry.
    """

    def __init__(self, missing_blocks: list[int]) -> None:
        self.missing_blocks = sorted(int(b) for b in missing_blocks)
        listed = ", ".join(str(b) for b in self.missing_blocks)
        super().__init__(f"copy source block(s) not landed: {listed}")


class BackfillAlreadyRunning(RestorationError):
    """A background backfill is already active."""


class BackfillNotRunning(RestorationError):
    """No background backfill is active to cancel."""

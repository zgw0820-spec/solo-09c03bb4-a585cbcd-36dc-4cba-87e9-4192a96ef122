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


class BackfillAlreadyRunning(RestorationError):
    """A background backfill is already active."""


class BackfillNotRunning(RestorationError):
    """No background backfill is active to cancel."""

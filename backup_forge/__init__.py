"""backup-forge: incremental, deduplicating backups from scratch (stdlib only)."""

from .retention import prune, select_keep
from .snapshot import create_snapshot, list_snapshots, load_snapshot, restore_snapshot, verify
from .store import (
    DEFAULT_CHUNK_SIZE,
    BackupError,
    ChunkStore,
    CorruptChunkError,
    MissingChunkError,
)

__version__ = "0.1.0"

__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "BackupError",
    "ChunkStore",
    "CorruptChunkError",
    "MissingChunkError",
    "create_snapshot",
    "list_snapshots",
    "load_snapshot",
    "prune",
    "restore_snapshot",
    "select_keep",
    "verify",
]

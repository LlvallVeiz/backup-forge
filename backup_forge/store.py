"""Content-addressed chunk store for backup-forge.

Design
------
Every file is split into fixed-size chunks (64 KiB by default, configurable
at ``init`` time).  A chunk's identity is the SHA-256 hex digest of its raw
bytes, and it is stored exactly once at::

    <repo>/chunks/<first-2-hex-chars>/<remaining-62-hex-chars>

Because the address *is* the content hash, deduplication falls out for
free: identical chunks -- whether from the same file, different files, or
different snapshots -- map to the same path and are never rewritten.
Verification is equally direct: re-hash the stored bytes and compare with
the address.

Fixed-size chunking is a deliberate, documented trade-off.  It is simple,
deterministic, and deduplicates perfectly for unchanged files and for
in-place edits.  Its weakness versus content-defined chunking (CDC, e.g. a
rolling hash) is that inserting bytes near the start of a file shifts every
later chunk boundary, so later chunks no longer match.  CDC would fix that
at the cost of more complexity; the manifest format (an ordered list of
chunk ids per file) already accommodates variable-size chunks, so CDC
could be added later without changing the on-disk layout.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_CHUNK_SIZE = 64 * 1024  # 64 KiB
REPO_VERSION = 1
_HEX = set("0123456789abcdef")


class BackupError(Exception):
    """Any user-facing backup-forge failure (bad repo, corrupt chunk, ...)."""


class MissingChunkError(BackupError):
    """A chunk referenced by a manifest is absent from the store."""


class CorruptChunkError(BackupError):
    """A stored chunk's bytes do not hash to its chunk id."""


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    """Write ``data`` to ``path`` atomically (temp file in same dir + replace).

    A crash mid-write leaves either the old file or the complete new file,
    never a truncated one.  The temp file lives in the destination
    directory so ``os.replace`` is a same-filesystem rename.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


class ChunkStore:
    """A backup repository: config + chunk store + snapshot manifests."""

    def __init__(self, repo: str | os.PathLike):
        self.repo = Path(repo)
        self.chunks_dir = self.repo / "chunks"
        self.snapshots_dir = self.repo / "snapshots"
        self.config_path = self.repo / "config.json"
        self.config: dict = {}

    # -- repository lifecycle ------------------------------------------------

    @classmethod
    def init(cls, repo: str | os.PathLike, chunk_size: int = DEFAULT_CHUNK_SIZE) -> "ChunkStore":
        if chunk_size <= 0:
            raise BackupError("chunk size must be a positive number of bytes")
        store = cls(repo)
        if store.config_path.exists():
            raise BackupError(f"repository already initialised: {store.repo}")
        if store.repo.exists() and any(store.repo.iterdir()):
            raise BackupError(f"refusing to initialise in non-empty directory: {store.repo}")
        store.chunks_dir.mkdir(parents=True, exist_ok=True)
        store.snapshots_dir.mkdir(parents=True, exist_ok=True)
        store.config = {
            "version": REPO_VERSION,
            "chunk_size": int(chunk_size),
            "created_at": utcnow().isoformat(),
        }
        atomic_write_bytes(
            store.config_path,
            (json.dumps(store.config, indent=2, sort_keys=True) + "\n").encode("utf-8"),
        )
        return store

    @classmethod
    def open(cls, repo: str | os.PathLike) -> "ChunkStore":
        store = cls(repo)
        if not store.config_path.is_file():
            raise BackupError(f"not a backup-forge repository (no config.json): {store.repo}")
        try:
            store.config = json.loads(store.config_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise BackupError(f"cannot read repository config: {exc}") from exc
        if store.config.get("version") != REPO_VERSION:
            raise BackupError(f"unsupported repository version: {store.config.get('version')!r}")
        store.chunks_dir.mkdir(parents=True, exist_ok=True)
        store.snapshots_dir.mkdir(parents=True, exist_ok=True)
        return store

    @property
    def chunk_size(self) -> int:
        return int(self.config.get("chunk_size", DEFAULT_CHUNK_SIZE))

    # -- chunks ---------------------------------------------------------------

    @staticmethod
    def _validate_chunk_id(chunk_id: str) -> str:
        if len(chunk_id) != 64 or any(c not in _HEX for c in chunk_id):
            raise BackupError(f"invalid chunk id: {chunk_id!r}")
        return chunk_id

    def chunk_path(self, chunk_id: str) -> Path:
        self._validate_chunk_id(chunk_id)
        return self.chunks_dir / chunk_id[:2] / chunk_id[2:]

    def has_chunk(self, chunk_id: str) -> bool:
        return self.chunk_path(chunk_id).is_file()

    def put_chunk(self, data: bytes) -> tuple[str, bool]:
        """Store ``data``; return ``(chunk_id, is_new)``.

        Existing chunks are never rewritten -- that is the deduplication.
        """
        chunk_id = sha256_hex(data)
        path = self.chunk_path(chunk_id)
        if path.is_file():
            return chunk_id, False
        atomic_write_bytes(path, data)
        return chunk_id, True

    def get_chunk(self, chunk_id: str) -> bytes:
        """Read and hash-verify a chunk."""
        path = self.chunk_path(chunk_id)
        if not path.is_file():
            raise MissingChunkError(f"missing chunk {chunk_id}")
        data = path.read_bytes()
        if sha256_hex(data) != chunk_id:
            raise CorruptChunkError(f"corrupt chunk {chunk_id}: content hash mismatch")
        return data

    def delete_chunk(self, chunk_id: str) -> int:
        """Delete a chunk, returning the number of bytes freed (0 if absent)."""
        path = self.chunk_path(chunk_id)
        try:
            size = path.stat().st_size
            path.unlink()
        except FileNotFoundError:
            return 0
        # Best-effort tidy-up of the now possibly empty fan-out directory.
        try:
            path.parent.rmdir()
        except OSError:
            pass
        return size

    def iter_chunk_ids(self):
        """Yield every chunk id currently stored (ignoring temp files)."""
        if not self.chunks_dir.is_dir():
            return
        for fanout in sorted(self.chunks_dir.iterdir()):
            if not fanout.is_dir() or len(fanout.name) != 2:
                continue
            for entry in sorted(fanout.iterdir()):
                chunk_id = fanout.name + entry.name
                if entry.is_file() and len(chunk_id) == 64 and all(c in _HEX for c in chunk_id):
                    yield chunk_id

    def stored_bytes(self) -> int:
        return sum(self.chunk_path(cid).stat().st_size for cid in self.iter_chunk_ids())

    def chunk_file(self, path: Path) -> tuple[list[str], int, int, int]:
        """Chunk one file into the store.

        Returns ``(chunk_ids, file_size, new_chunk_count, new_bytes)``.
        """
        chunk_ids: list[str] = []
        size = new_chunks = new_bytes = 0
        with open(path, "rb") as fh:
            while True:
                data = fh.read(self.chunk_size)
                if not data:
                    break
                chunk_id, is_new = self.put_chunk(data)
                chunk_ids.append(chunk_id)
                size += len(data)
                if is_new:
                    new_chunks += 1
                    new_bytes += len(data)
        return chunk_ids, size, new_chunks, new_bytes

    # -- statistics -------------------------------------------------------------

    def stats(self) -> dict:
        from .snapshot import list_snapshots  # local import: avoids a cycle

        snapshots = list_snapshots(self)
        chunk_ids = list(self.iter_chunk_ids())
        stored = self.stored_bytes()
        logical = sum(int(s.get("total_bytes", 0)) for s in snapshots)
        return {
            "snapshots": len(snapshots),
            "chunks": len(chunk_ids),
            "stored_bytes": stored,
            "logical_bytes": logical,
            # >1 means deduplication is saving space across snapshots.
            "dedup_ratio": (logical / stored) if stored else 0.0,
            "chunk_size": self.chunk_size,
        }

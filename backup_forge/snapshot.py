"""Snapshot manifests: creation (backup), listing, restore, verification.

A snapshot is one JSON manifest in ``<repo>/snapshots/<id>.json``::

    {
      "id": "20261218T094500123456Z-1a2b3c4d",
      "created_at": "2026-12-18T09:45:00.123456+00:00",
      "label": "before-upgrade" | null,
      "source_name": "documents",
      "chunk_size": 65536,
      "total_bytes": 12345,
      "file_count": 3,
      "new_chunks": 2,
      "new_bytes": 70000,
      "files": [
        {"path": "a/b.txt", "type": "file", "size": 5, "mode": 420,
         "mtime": 1766..., "chunks": ["<sha256>", ...]},
        {"path": "empty", "type": "dir", "mode": 493, "mtime": ...},
        {"path": "link", "type": "symlink", "link_target": "a/b.txt",
         "mtime": ...}
      ]
    }

Paths are relative POSIX paths.  Symlinks are recorded by target and never
followed.  Empty directories are explicit ``dir`` entries, so they survive
a round trip.  Manifests are written atomically (temp file + ``os.replace``).
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
from datetime import datetime
from pathlib import Path, PurePosixPath

from .store import BackupError, ChunkStore, atomic_write_bytes, utcnow


# --------------------------------------------------------------------------- #
# Safety helpers
# --------------------------------------------------------------------------- #

def _is_within(child: Path, parent: Path) -> bool:
    """True if resolved ``child`` equals or lives under resolved ``parent``."""
    try:
        child.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def validate_entry_path(raw: str) -> PurePosixPath:
    """Reject manifest paths that could escape the restore destination.

    Absolute paths, ``..`` components, empty paths, NUL bytes, backslash
    separators (a traversal vector on some platforms) and ``.`` components
    are all refused.  This runs over *every* entry before restore writes
    anything, so a hostile or corrupted manifest writes nothing at all.
    """
    if not raw or "\x00" in raw or "\\" in raw:
        raise BackupError(f"unsafe path in manifest: {raw!r}")
    path = PurePosixPath(raw)
    if path.is_absolute() or any(part in ("", ".", "..") for part in path.parts):
        raise BackupError(f"unsafe path in manifest: {raw!r}")
    return path


def _check_no_symlink_ancestors(entries: list[dict]) -> None:
    """Refuse entries nested under a symlinked directory entry.

    Restoring ``link -> /etc`` followed by ``link/passwd`` would write
    through the symlink and escape the destination, even though each path
    individually looks relative and safe.
    """
    symlink_paths = {e["path"] for e in entries if e.get("type") == "symlink"}
    for entry in entries:
        parts = PurePosixPath(entry["path"]).parts
        for i in range(1, len(parts)):
            if "/".join(parts[:i]) in symlink_paths:
                raise BackupError(
                    f"manifest entry {entry['path']!r} is nested under a symlink; refusing restore"
                )


# --------------------------------------------------------------------------- #
# Backup
# --------------------------------------------------------------------------- #

def _entry_for_file(store: ChunkStore, full: Path, rel: str) -> tuple[dict, int, int]:
    st = full.lstat()
    chunks, size, new_chunks, new_bytes = store.chunk_file(full)
    entry = {
        "path": rel,
        "type": "file",
        "size": size,
        "mode": stat.S_IMODE(st.st_mode),
        "mtime": st.st_mtime,
        "chunks": chunks,
    }
    return entry, new_chunks, new_bytes


def _scan_source(store: ChunkStore, source: Path) -> tuple[list[dict], int, int]:
    """Walk ``source`` (a directory, file, or symlink), chunking files."""
    entries: list[dict] = []
    new_chunks = new_bytes = 0

    if source.is_symlink() or source.is_file():
        rel = source.name
        if source.is_symlink():
            st = source.lstat()
            entries.append({
                "path": rel, "type": "symlink",
                "link_target": os.readlink(source), "mtime": st.st_mtime,
            })
        else:
            entry, nc, nb = _entry_for_file(store, source, rel)
            entries.append(entry)
            new_chunks, new_bytes = nc, nb
        return entries, new_chunks, new_bytes

    if not source.is_dir():
        raise BackupError(f"source does not exist or is not a file/directory: {source}")

    for dirpath, dirnames, filenames in os.walk(source, followlinks=False):
        dirnames.sort()
        filenames.sort()
        current = Path(dirpath)
        # Symlinks to directories appear in dirnames: record, never descend.
        real_dirs = []
        for name in dirnames:
            full = current / name
            rel = full.relative_to(source).as_posix()
            if full.is_symlink():
                entries.append({
                    "path": rel, "type": "symlink",
                    "link_target": os.readlink(full), "mtime": full.lstat().st_mtime,
                })
            else:
                real_dirs.append(name)
                st = full.lstat()
                entries.append({
                    "path": rel, "type": "dir",
                    "mode": stat.S_IMODE(st.st_mode), "mtime": st.st_mtime,
                })
        dirnames[:] = real_dirs

        for name in filenames:
            full = current / name
            rel = full.relative_to(source).as_posix()
            if full.is_symlink():
                entries.append({
                    "path": rel, "type": "symlink",
                    "link_target": os.readlink(full), "mtime": full.lstat().st_mtime,
                })
            elif full.is_file():
                entry, nc, nb = _entry_for_file(store, full, rel)
                entries.append(entry)
                new_chunks += nc
                new_bytes += nb
            # FIFOs / sockets / devices are skipped: they have no stable
            # byte content to back up (documented limitation).

    entries.sort(key=lambda e: e["path"])
    return entries, new_chunks, new_bytes


def create_snapshot(
    store: ChunkStore,
    source: str | os.PathLike,
    label: str | None = None,
    now: datetime | None = None,
) -> dict:
    """Back up ``source`` into ``store`` and return the manifest dict."""
    source_path = Path(source)
    if not source_path.exists() and not source_path.is_symlink():
        raise BackupError(f"source does not exist: {source_path}")
    # A repo inside the source would back itself up (growing without
    # bound); a source inside the repo would corrupt the store layout.
    if _is_within(source_path, store.repo):
        raise BackupError("refusing to back up a source inside the repository")
    if _is_within(store.repo, source_path):
        raise BackupError("refusing to back up: repository is inside the source")

    entries, new_chunks, new_bytes = _scan_source(store, source_path)
    created = now or utcnow()
    manifest: dict = {
        "created_at": created.isoformat(),
        "label": label,
        "source_name": source_path.resolve().name or str(source_path),
        "chunk_size": store.chunk_size,
        "total_bytes": sum(e.get("size", 0) for e in entries),
        "file_count": sum(1 for e in entries if e["type"] == "file"),
        "new_chunks": new_chunks,
        "new_bytes": new_bytes,
        "files": entries,
    }
    # Id = UTC timestamp + short hash of the manifest content.  Sortable,
    # human-readable, and collision-resistant for same-instant snapshots.
    digest = hashlib.sha256(
        json.dumps(manifest, sort_keys=True).encode("utf-8")
    ).hexdigest()[:8]
    stamp = created.strftime("%Y%m%dT%H%M%S%fZ")
    snapshot_id = f"{stamp}-{digest}"
    suffix = 2
    while (store.snapshots_dir / f"{snapshot_id}.json").exists():
        snapshot_id = f"{stamp}-{digest}-{suffix}"
        suffix += 1
    manifest = {"id": snapshot_id, **manifest}

    atomic_write_bytes(
        store.snapshots_dir / f"{snapshot_id}.json",
        (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8"),
    )
    return manifest


# --------------------------------------------------------------------------- #
# Listing / loading
# --------------------------------------------------------------------------- #

def list_snapshots(store: ChunkStore) -> list[dict]:
    """All manifests, oldest first (by created_at, then id)."""
    snapshots = []
    if store.snapshots_dir.is_dir():
        for path in sorted(store.snapshots_dir.glob("*.json")):
            try:
                snapshots.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, json.JSONDecodeError) as exc:
                raise BackupError(f"cannot read snapshot manifest {path.name}: {exc}") from exc
    snapshots.sort(key=lambda s: (s.get("created_at", ""), s.get("id", "")))
    return snapshots


def load_snapshot(store: ChunkStore, snapshot_ref: str) -> dict:
    """Load by exact id, unique id prefix, or ``latest``."""
    snapshots = list_snapshots(store)
    if not snapshots:
        raise BackupError("repository has no snapshots")
    if snapshot_ref == "latest":
        return snapshots[-1]
    exact = [s for s in snapshots if s["id"] == snapshot_ref]
    if exact:
        return exact[0]
    matches = [s for s in snapshots if s["id"].startswith(snapshot_ref)]
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise BackupError(f"snapshot not found: {snapshot_ref}")
    raise BackupError(f"ambiguous snapshot prefix {snapshot_ref!r}: {len(matches)} matches")


def referenced_chunk_ids(snapshots: list[dict]) -> set[str]:
    refs: set[str] = set()
    for snap in snapshots:
        for entry in snap.get("files", []):
            refs.update(entry.get("chunks", []))
    return refs


# --------------------------------------------------------------------------- #
# Restore
# --------------------------------------------------------------------------- #

def restore_snapshot(
    store: ChunkStore,
    snapshot_ref: str,
    dest: str | os.PathLike,
    force: bool = False,
) -> dict:
    """Restore a snapshot into ``dest``; returns the manifest.

    Refuses a non-empty destination unless ``force`` is set.  With
    ``force``, same-named files/symlinks are overwritten but unrelated
    files already in ``dest`` are left alone (restore never deletes).
    Every chunk is hash-verified as it is written, so corruption aborts
    the restore instead of silently producing bad data.
    """
    manifest = load_snapshot(store, snapshot_ref)
    entries = manifest.get("files", [])

    # Validate the whole manifest before writing a single byte.
    for entry in entries:
        validate_entry_path(entry["path"])
        if entry.get("type") not in ("file", "dir", "symlink"):
            raise BackupError(f"unknown entry type in manifest: {entry.get('type')!r}")
    _check_no_symlink_ancestors(entries)

    dest_path = Path(dest)
    if dest_path.exists() and not dest_path.is_dir():
        raise BackupError(f"destination exists and is not a directory: {dest_path}")
    if dest_path.is_dir() and any(dest_path.iterdir()) and not force:
        raise BackupError(
            f"destination is not empty: {dest_path} (use --force to restore into it)"
        )
    dest_path.mkdir(parents=True, exist_ok=True)
    dest_resolved = dest_path.resolve()

    def target_for(entry: dict) -> Path:
        target = dest_path.joinpath(*PurePosixPath(entry["path"]).parts)
        # Belt and braces: even if a parent was swapped for a symlink
        # mid-restore, the resolved parent must stay inside dest.
        parent = target.parent
        parent.mkdir(parents=True, exist_ok=True)
        if not _is_within(parent, dest_resolved):
            raise BackupError(f"restore path escapes destination: {entry['path']!r}")
        return target

    # Directories first (shallow to deep), then files, then symlinks.
    dirs = sorted(
        (e for e in entries if e["type"] == "dir"),
        key=lambda e: (len(PurePosixPath(e["path"]).parts), e["path"]),
    )
    for entry in dirs:
        target = target_for(entry)
        if target.is_symlink() or (target.exists() and not target.is_dir()):
            if not force:
                raise BackupError(f"cannot restore directory over existing file: {target}")
            target.unlink()
        target.mkdir(parents=True, exist_ok=True)

    for entry in (e for e in entries if e["type"] == "file"):
        target = target_for(entry)
        if target.is_dir() and not target.is_symlink():
            raise BackupError(f"cannot restore file over existing directory: {target}")
        # Stream chunks (each hash-verified) to a temp file, then rename,
        # so a corrupt/missing chunk never leaves a half-written file.
        tmp = target.with_name(target.name + ".backup-forge-tmp")
        try:
            written = 0
            with open(tmp, "wb") as fh:
                for chunk_id in entry.get("chunks", []):
                    data = store.get_chunk(chunk_id)
                    fh.write(data)
                    written += len(data)
            if written != entry.get("size", written):
                raise BackupError(
                    f"size mismatch restoring {entry['path']}: "
                    f"manifest says {entry.get('size')}, chunks gave {written}"
                )
            os.replace(tmp, target)
        except BaseException:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise
        if "mode" in entry:
            os.chmod(target, entry["mode"] & 0o777)
        if "mtime" in entry:
            os.utime(target, (entry["mtime"], entry["mtime"]))

    for entry in (e for e in entries if e["type"] == "symlink"):
        target = target_for(entry)
        if target.is_dir() and not target.is_symlink():
            raise BackupError(f"cannot restore symlink over existing directory: {target}")
        if target.is_symlink() or target.exists():
            if not force and any(dest_path.iterdir()):
                raise BackupError(f"cannot overwrite existing path: {target}")
            target.unlink()
        os.symlink(entry["link_target"], target)
        if "mtime" in entry:
            try:
                os.utime(target, (entry["mtime"], entry["mtime"]), follow_symlinks=False)
            except (OSError, NotImplementedError):
                pass

    # Directory modes/mtimes last, deepest first, so writing children
    # does not clobber the restored timestamps.
    for entry in reversed(dirs):
        target = dest_path.joinpath(*PurePosixPath(entry["path"]).parts)
        if "mode" in entry:
            os.chmod(target, entry["mode"] & 0o777)
        if "mtime" in entry:
            os.utime(target, (entry["mtime"], entry["mtime"]))

    return manifest


# --------------------------------------------------------------------------- #
# Verify
# --------------------------------------------------------------------------- #

def verify(store: ChunkStore, snapshot_ref: str | None = None) -> dict:
    """Re-hash chunks and report missing/corrupt ones.

    With no ``snapshot_ref``, every chunk referenced by any snapshot must
    exist, and every chunk physically stored is re-hashed.  With a ref,
    only that snapshot's chunks are checked.
    """
    if snapshot_ref is not None:
        snapshots = [load_snapshot(store, snapshot_ref)]
        to_hash = referenced_chunk_ids(snapshots)
    else:
        snapshots = list_snapshots(store)
        to_hash = referenced_chunk_ids(snapshots) | set(store.iter_chunk_ids())

    missing, corrupt = [], []
    for chunk_id in sorted(to_hash):
        path = store.chunk_path(chunk_id)
        if not path.is_file():
            missing.append(chunk_id)
            continue
        if hashlib.sha256(path.read_bytes()).hexdigest() != chunk_id:
            corrupt.append(chunk_id)
    return {
        "ok": not missing and not corrupt,
        "checked": len(to_hash),
        "missing": missing,
        "corrupt": corrupt,
        "snapshots": len(snapshots),
    }

# backup-forge

An incremental, deduplicating backup tool built from scratch in pure
Python (standard library only, Python ≥ 3.10). It stores file content in a
**content-addressed chunk store** and describes each backup with a JSON
**snapshot manifest**, in the spirit of restic/Borg but small enough to
read in one sitting.

## Design

### Content-addressed chunks

Every file is split into **fixed-size chunks** (64 KiB by default,
configurable at `init` time). A chunk's id is the SHA-256 hex digest of
its raw bytes, and it is stored exactly once at:

```
<repo>/chunks/<first-2-hex-chars>/<remaining-62-hex-chars>
```

Because the address *is* the content hash:

- **Deduplication is automatic.** Identical chunks — from the same file,
  different files, or different snapshots — map to the same path and are
  never rewritten. Backing up unchanged data adds zero new chunks; editing
  one byte of a large file adds only the chunk(s) containing the edit.
- **Verification is trivial.** Re-hash the stored bytes; if the digest
  doesn't match the chunk id, the chunk is corrupt. Every chunk is also
  hash-checked while restoring, so corruption aborts a restore instead of
  silently producing bad data.
- The two-character fan-out directory keeps any single directory from
  accumulating hundreds of thousands of entries.

**Fixed-size vs. content-defined chunking (CDC):** fixed-size chunking is
simple and deterministic, and deduplicates perfectly for unchanged files
and in-place edits. Its weakness is that inserting bytes near the start
of a file shifts every later chunk boundary, so subsequent chunks no
longer match previously stored ones. CDC (a rolling hash chooses
boundaries based on content) fixes that at the cost of complexity. The
manifest format — an ordered list of chunk ids per file — already
supports variable-size chunks, so CDC could be added later without
changing the repository layout.

### Snapshot manifests

Each backup writes one JSON manifest to `<repo>/snapshots/<id>.json`:

```json
{
  "id": "20261218T094500123456Z-1a2b3c4d",
  "created_at": "2026-12-18T09:45:00.123456+00:00",
  "label": "before-upgrade",
  "source_name": "documents",
  "chunk_size": 65536,
  "total_bytes": 12345,
  "file_count": 3,
  "new_chunks": 2,
  "new_bytes": 70000,
  "files": [
    {"path": "a/b.txt", "type": "file", "size": 5, "mode": 420,
     "mtime": 1766000000.0, "chunks": ["<sha256>", "..."]},
    {"path": "empty-dir", "type": "dir", "mode": 493, "mtime": 1766000000.0},
    {"path": "link", "type": "symlink", "link_target": "a/b.txt",
     "mtime": 1766000000.0}
  ]
}
```

- Snapshot ids are a UTC timestamp plus a short hash of the manifest
  content: sortable, human-readable, collision-resistant. Commands accept
  a full id, a unique prefix, or `latest`.
- Paths are relative POSIX paths. Empty directories are explicit `dir`
  entries, so they survive a round trip. Symlinks are recorded by target
  and **never followed** (a symlink to a directory is stored as a link,
  not descended into; dangling links round-trip too).
- File modes and mtimes are preserved. Manifests (and chunks) are written
  **atomically**: temp file in the same directory, fsync, `os.replace` —
  a crash never leaves a truncated manifest.

### Repository layout

```
<repo>/
├── config.json          # format version, chunk size, creation time
├── chunks/ab/cdef...    # content-addressed chunks (SHA-256)
└── snapshots/<id>.json  # one JSON manifest per snapshot
```

## Usage

```bash
# Create a repository (optionally with a custom chunk size)
python -m backup_forge init ~/backups/repo
python -m backup_forge init ~/backups/repo --chunk-size 262144

# Back up a directory (or a single file); repeat freely — dedup makes
# unchanged data nearly free
python -m backup_forge backup ~/backups/repo ~/documents --label before-upgrade
# snapshot 20261218T094500123456Z-1a2b3c4d: 128 files, 42.0 MiB logical, 37 new chunks (2.3 MiB)

python -m backup_forge list ~/backups/repo
python -m backup_forge stats ~/backups/repo     # snapshots, chunks, dedup ratio

# Restore (full id, unique prefix, or "latest"); destination must be
# empty unless --force is given
python -m backup_forge restore ~/backups/repo latest ~/restore-here
python -m backup_forge restore ~/backups/repo 20261218 ~/restore-here --force

# Re-hash every chunk; reports MISSING/CORRUPT and exits nonzero on any
python -m backup_forge verify ~/backups/repo
python -m backup_forge verify ~/backups/repo latest   # just one snapshot

# Retention: expire old snapshots and garbage-collect unreferenced chunks
python -m backup_forge prune ~/backups/repo --keep-last 10 --dry-run
python -m backup_forge prune ~/backups/repo --keep-daily 7 --keep-weekly 4
```

It is also a library:

```python
from backup_forge import ChunkStore, create_snapshot, restore_snapshot, verify, prune

store = ChunkStore.init("~/backups/repo")          # or ChunkStore.open(...)
manifest = create_snapshot(store, "~/documents", label="nightly")
print(manifest["id"], manifest["new_chunks"], "new chunks")
assert verify(store)["ok"]
restore_snapshot(store, "latest", "~/restore-here")
prune(store, keep_last=10, keep_daily=7)
```

## Retention semantics

Modelled on restic's `forget`. Rules combine as a **union** — a snapshot
kept by any rule is kept:

- `--keep-last N` — the N newest snapshots.
- `--keep-daily D` — the newest snapshot of each of the D most recent
  calendar days (UTC) **that have snapshots**.
- `--keep-weekly W` — the newest snapshot of each of the W most recent
  ISO weeks that have snapshots.

Counting only days/weeks with backups means a gap in your backup schedule
does not expire old history. `prune` deletes expired manifests first, then
deletes only chunks no longer referenced by any remaining snapshot —
chunks shared with a kept snapshot are never touched — and reports how
many chunks/bytes were freed. `--dry-run` prints the same report without
deleting anything.

## Safety

- Restore refuses a non-empty destination without `--force`; with
  `--force` it overwrites same-named paths but never deletes unrelated
  files.
- Backup refuses a source inside the repository, and a repository inside
  the source (which would back itself up, growing without bound).
- Restore validates the **entire manifest before writing anything**:
  absolute paths, `..` components, and entries nested under a symlinked
  directory are rejected, so a hostile or corrupted manifest cannot write
  outside the destination (path-traversal protection).
- Files are restored via a temp file + rename, and each chunk is
  hash-verified as written, so a missing/corrupt chunk aborts cleanly
  without leaving half-written files.
- `verify` exits nonzero if any chunk is missing or corrupt, making it
  suitable for cron/systemd timers.

## Limitations

- **No encryption or compression.** Chunks are stored as raw bytes.
  Anyone with read access to the repository can read your files — put the
  repo on an encrypted volume if that matters.
- **Fixed-size chunking** (see above): byte insertions shift chunk
  boundaries and reduce dedup for that file.
- **No hardlink, xattr, ACL, or ownership preservation.** Modes and
  mtimes are kept; uid/gid and extended attributes are not.
- **Special files** (FIFOs, sockets, devices) are skipped — they have no
  stable byte content to back up.
- **Single-process, local filesystem only.** No locking against
  concurrent backups to the same repo, no remote/network backends.
- Restoring with `--force` does not delete files that are absent from the
  snapshot; it is an overlay, not a sync.

## Development

```bash
python -m unittest discover -s tests -v
```

Tests cover backup/restore round trips (nested trees, binary data, empty
files/dirs), deduplication accounting, corruption/missing-chunk
detection, prune + garbage collection, daily/weekly retention with
fabricated dates, symlink round trips, path-traversal rejection, and CLI
smoke tests through `main()`.

## License

MIT — see [LICENSE](LICENSE).

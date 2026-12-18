"""Command-line interface for backup-forge.

Usage::

    python -m backup_forge init <repo> [--chunk-size BYTES]
    python -m backup_forge backup <repo> <source> [--label TEXT]
    python -m backup_forge restore <repo> <snapshot|latest|prefix> <dest> [--force]
    python -m backup_forge list <repo>
    python -m backup_forge verify <repo> [snapshot]
    python -m backup_forge prune <repo> [--keep-last N] [--keep-daily D]
                                        [--keep-weekly W] [--dry-run]
    python -m backup_forge stats <repo>

``main()`` returns an exit code (0 success, 1 failure) instead of raising,
so it is directly unit-testable and usable as a console entry point.
"""

from __future__ import annotations

import argparse
import sys

from .retention import prune
from .snapshot import create_snapshot, list_snapshots, restore_snapshot, verify
from .store import DEFAULT_CHUNK_SIZE, BackupError, ChunkStore


def _fmt_bytes(n: int) -> str:
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{n} B"  # pragma: no cover


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="backup-forge",
        description="Incremental, deduplicating backup tool (content-addressed chunks + JSON snapshot manifests).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="initialise a new repository")
    p.add_argument("repo")
    p.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE,
                   help=f"fixed chunk size in bytes (default {DEFAULT_CHUNK_SIZE})")

    p = sub.add_parser("backup", help="back up a file or directory as a new snapshot")
    p.add_argument("repo")
    p.add_argument("source")
    p.add_argument("--label", default=None, help="human-readable snapshot label")

    p = sub.add_parser("restore", help="restore a snapshot into a destination directory")
    p.add_argument("repo")
    p.add_argument("snapshot", help="snapshot id, unique prefix, or 'latest'")
    p.add_argument("dest")
    p.add_argument("--force", action="store_true",
                   help="allow restoring into a non-empty destination (overwrites same-named paths)")

    p = sub.add_parser("list", help="list snapshots, oldest first")
    p.add_argument("repo")

    p = sub.add_parser("verify", help="re-hash chunks; report missing/corrupt (exit 1 if any)")
    p.add_argument("repo")
    p.add_argument("snapshot", nargs="?", default=None,
                   help="optionally verify only this snapshot's chunks")

    p = sub.add_parser("prune", help="expire snapshots per retention policy and GC unreferenced chunks")
    p.add_argument("repo")
    p.add_argument("--keep-last", type=int, default=None, help="keep the N newest snapshots")
    p.add_argument("--keep-daily", type=int, default=None,
                   help="keep the newest snapshot of each of the D most recent days with backups")
    p.add_argument("--keep-weekly", type=int, default=None,
                   help="keep the newest snapshot of each of the W most recent ISO weeks with backups")
    p.add_argument("--dry-run", action="store_true", help="report what would be removed, delete nothing")

    p = sub.add_parser("stats", help="repository statistics (snapshots, chunks, dedup ratio)")
    p.add_argument("repo")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "init":
            store = ChunkStore.init(args.repo, chunk_size=args.chunk_size)
            print(f"initialised repository at {store.repo} (chunk size {store.chunk_size} bytes)")
            return 0

        store = ChunkStore.open(args.repo)

        if args.command == "backup":
            manifest = create_snapshot(store, args.source, label=args.label)
            print(
                f"snapshot {manifest['id']}: {manifest['file_count']} files, "
                f"{_fmt_bytes(manifest['total_bytes'])} logical, "
                f"{manifest['new_chunks']} new chunks ({_fmt_bytes(manifest['new_bytes'])})"
            )
            return 0

        if args.command == "restore":
            manifest = restore_snapshot(store, args.snapshot, args.dest, force=args.force)
            print(f"restored snapshot {manifest['id']} to {args.dest}")
            return 0

        if args.command == "list":
            snapshots = list_snapshots(store)
            if not snapshots:
                print("(no snapshots)")
            for snap in snapshots:
                label = f"  [{snap['label']}]" if snap.get("label") else ""
                print(
                    f"{snap['id']}  {snap['created_at']}  "
                    f"{snap.get('file_count', 0)} files  "
                    f"{_fmt_bytes(snap.get('total_bytes', 0))}{label}"
                )
            return 0

        if args.command == "verify":
            report = verify(store, args.snapshot)
            for chunk_id in report["missing"]:
                print(f"MISSING {chunk_id}")
            for chunk_id in report["corrupt"]:
                print(f"CORRUPT {chunk_id}")
            if report["ok"]:
                print(f"verify OK: {report['checked']} chunks checked, all intact")
                return 0
            print(
                f"verify FAILED: {len(report['missing'])} missing, "
                f"{len(report['corrupt'])} corrupt of {report['checked']} chunks checked",
                file=sys.stderr,
            )
            return 1

        if args.command == "prune":
            report = prune(
                store,
                keep_last=args.keep_last,
                keep_daily=args.keep_daily,
                keep_weekly=args.keep_weekly,
                dry_run=args.dry_run,
            )
            verb = "would remove" if report["dry_run"] else "removed"
            for snapshot_id in report["removed_snapshots"]:
                print(f"{verb} snapshot {snapshot_id}")
            print(
                f"prune: kept {len(report['kept_snapshots'])} snapshots, "
                f"{verb} {report['deleted_chunks']} unreferenced chunks, "
                f"freed {_fmt_bytes(report['freed_bytes'])}"
            )
            return 0

        if args.command == "stats":
            stats = store.stats()
            print(f"snapshots:     {stats['snapshots']}")
            print(f"chunks:        {stats['chunks']} (chunk size {stats['chunk_size']} bytes)")
            print(f"stored:        {_fmt_bytes(stats['stored_bytes'])}")
            print(f"logical:       {_fmt_bytes(stats['logical_bytes'])} (sum over snapshots)")
            print(f"dedup ratio:   {stats['dedup_ratio']:.2f}x")
            return 0

    except BackupError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 2  # pragma: no cover - argparse guarantees a known command


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

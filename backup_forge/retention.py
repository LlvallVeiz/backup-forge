"""Retention policy and pruning (snapshot expiry + chunk garbage collection).

Semantics (modelled on restic's ``forget``):

* ``keep_last=N``    -- keep the N newest snapshots.
* ``keep_daily=D``   -- keep the newest snapshot of each of the D most
  recent calendar days (UTC) that have snapshots.
* ``keep_weekly=W``  -- keep the newest snapshot of each of the W most
  recent ISO weeks that have snapshots.

When several rules are given, a snapshot kept by *any* rule is kept
(union).  Daily/weekly count days/weeks *that have snapshots*, not
calendar days since today, so a gap in backups does not expire history.

Pruning deletes the expired manifests first, then garbage-collects chunk
files no longer referenced by any remaining snapshot.  Chunks shared with
a kept snapshot are never deleted.  The report includes how many chunks
and bytes were freed; ``dry_run`` computes the same report without
deleting anything.
"""

from __future__ import annotations

from datetime import datetime

from .snapshot import list_snapshots, referenced_chunk_ids
from .store import BackupError, ChunkStore


def _parse_created(snapshot: dict) -> datetime:
    return datetime.fromisoformat(snapshot["created_at"])


def select_keep(
    snapshots: list[dict],
    keep_last: int | None = None,
    keep_daily: int | None = None,
    keep_weekly: int | None = None,
) -> tuple[set[str], list[dict]]:
    """Return ``(keep_ids, expired_snapshots)`` for a retention policy.

    ``snapshots`` may be in any order; they are sorted by ``created_at``
    (then id) internally.  At least one rule must be given.
    """
    rules = {"keep_last": keep_last, "keep_daily": keep_daily, "keep_weekly": keep_weekly}
    if all(v is None for v in rules.values()):
        raise BackupError("no retention rule given (use --keep-last/--keep-daily/--keep-weekly)")
    for name, value in rules.items():
        if value is not None and value < 0:
            raise BackupError(f"{name} must be >= 0")

    ordered = sorted(snapshots, key=lambda s: (s.get("created_at", ""), s.get("id", "")))
    keep: set[str] = set()

    if keep_last:
        keep.update(s["id"] for s in ordered[-keep_last:])

    def keep_latest_per_bucket(count: int | None, bucket_of) -> None:
        if not count:
            return
        latest: dict = {}
        for snap in ordered:  # oldest -> newest, so later wins per bucket
            latest[bucket_of(_parse_created(snap))] = snap["id"]
        # Most recent buckets first; ISO (year, week) and date both sort.
        for bucket in sorted(latest, reverse=True)[:count]:
            keep.add(latest[bucket])

    keep_latest_per_bucket(keep_daily, lambda dt: dt.date())
    keep_latest_per_bucket(keep_weekly, lambda dt: dt.isocalendar()[:2])  # (ISO year, week)

    expired = [s for s in ordered if s["id"] not in keep]
    return keep, expired


def prune(
    store: ChunkStore,
    keep_last: int | None = None,
    keep_daily: int | None = None,
    keep_weekly: int | None = None,
    dry_run: bool = False,
) -> dict:
    """Expire snapshots per policy and GC unreferenced chunks."""
    snapshots = list_snapshots(store)
    keep_ids, expired = select_keep(
        snapshots, keep_last=keep_last, keep_daily=keep_daily, keep_weekly=keep_weekly
    )
    remaining = [s for s in snapshots if s["id"] in keep_ids]
    still_referenced = referenced_chunk_ids(remaining)
    orphans = [cid for cid in store.iter_chunk_ids() if cid not in still_referenced]

    freed_bytes = 0
    if dry_run:
        freed_bytes = sum(store.chunk_path(cid).stat().st_size for cid in orphans)
    else:
        for snap in expired:
            (store.snapshots_dir / f"{snap['id']}.json").unlink(missing_ok=True)
        for chunk_id in orphans:
            freed_bytes += store.delete_chunk(chunk_id)

    return {
        "dry_run": dry_run,
        "kept_snapshots": [s["id"] for s in remaining],
        "removed_snapshots": [s["id"] for s in expired],
        "deleted_chunks": len(orphans),
        "freed_bytes": freed_bytes,
    }

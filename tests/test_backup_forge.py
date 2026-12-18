"""Real end-to-end tests for backup-forge (unittest, stdlib only)."""

import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from backup_forge import (  # noqa: E402
    BackupError,
    ChunkStore,
    CorruptChunkError,
    MissingChunkError,
    create_snapshot,
    list_snapshots,
    load_snapshot,
    prune,
    restore_snapshot,
    select_keep,
    verify,
)
from backup_forge.cli import main  # noqa: E402

CHUNK = 16  # tiny chunks so multi-chunk files stay small in tests


def write(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def tree_bytes(root: Path) -> dict:
    """Map relative path -> bytes for every regular file under root."""
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file() and not p.is_symlink()
    }


class BackupForgeTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.base = Path(self._tmp.name)
        self.repo = self.base / "repo"
        self.src = self.base / "src"
        self.src.mkdir()
        self.store = ChunkStore.init(self.repo, chunk_size=CHUNK)

    def backup(self, label=None, source=None):
        return create_snapshot(self.store, source or self.src, label=label)


class TestInitAndStore(BackupForgeTestCase):
    def test_init_layout_and_config(self):
        self.assertTrue((self.repo / "chunks").is_dir())
        self.assertTrue((self.repo / "snapshots").is_dir())
        config = json.loads((self.repo / "config.json").read_text())
        self.assertEqual(config["chunk_size"], CHUNK)
        self.assertEqual(config["version"], 1)

    def test_reinit_refused(self):
        with self.assertRaises(BackupError):
            ChunkStore.init(self.repo)

    def test_open_uninitialised_refused(self):
        with self.assertRaises(BackupError):
            ChunkStore.open(self.base / "nope")

    def test_chunk_addressing_and_dedup_no_rewrite(self):
        data = b"hello chunk store"
        chunk_id, is_new = self.store.put_chunk(data)
        self.assertTrue(is_new)
        self.assertEqual(chunk_id, hashlib.sha256(data).hexdigest())
        path = self.repo / "chunks" / chunk_id[:2] / chunk_id[2:]
        self.assertTrue(path.is_file())
        before = path.stat()
        again_id, again_new = self.store.put_chunk(data)
        self.assertEqual(again_id, chunk_id)
        self.assertFalse(again_new)
        after = path.stat()
        self.assertEqual((before.st_ino, before.st_mtime_ns), (after.st_ino, after.st_mtime_ns))
        self.assertEqual(self.store.get_chunk(chunk_id), data)

    def test_invalid_chunk_id_rejected(self):
        with self.assertRaises(BackupError):
            self.store.chunk_path("../../etc/passwd")


class TestRoundTrip(BackupForgeTestCase):
    def test_nested_binary_empty_file_empty_dir(self):
        write(self.src / "a.txt", b"alpha")
        write(self.src / "deep/nested/blob.bin", bytes(range(256)) * 3)
        write(self.src / "empty.txt", b"")
        (self.src / "hollow").mkdir()
        manifest = self.backup(label="first")
        self.assertEqual(manifest["label"], "first")
        self.assertEqual(manifest["file_count"], 3)

        dest = self.base / "out"
        restore_snapshot(self.store, manifest["id"], dest)
        self.assertEqual(tree_bytes(dest), tree_bytes(self.src))
        self.assertTrue((dest / "hollow").is_dir())
        self.assertEqual((dest / "empty.txt").read_bytes(), b"")

    def test_mode_and_mtime_preserved(self):
        f = write(self.src / "script.sh", b"#!/bin/sh\necho hi\n")
        os.chmod(f, 0o750)
        os.utime(f, (1_600_000_000, 1_600_000_000))
        manifest = self.backup()
        dest = self.base / "out"
        restore_snapshot(self.store, manifest["id"], dest)
        st = (dest / "script.sh").stat()
        self.assertEqual(st.st_mode & 0o777, 0o750)
        self.assertAlmostEqual(st.st_mtime, 1_600_000_000, delta=2)

    def test_empty_source_round_trip(self):
        manifest = self.backup()
        self.assertEqual(manifest["files"], [])
        dest = self.base / "out"
        restore_snapshot(self.store, "latest", dest)
        self.assertTrue(dest.is_dir())
        self.assertEqual(list(dest.iterdir()), [])

    def test_single_file_source(self):
        f = write(self.base / "lonely.txt", b"just me" * 10)
        manifest = self.backup(source=f)
        dest = self.base / "out"
        restore_snapshot(self.store, manifest["id"], dest)
        self.assertEqual((dest / "lonely.txt").read_bytes(), b"just me" * 10)

    def test_manifest_fields_and_no_temp_leftovers(self):
        write(self.src / "a.txt", b"x" * 40)
        manifest = self.backup(label="fields")
        on_disk = json.loads(
            (self.repo / "snapshots" / f"{manifest['id']}.json").read_text()
        )
        self.assertEqual(on_disk["id"], manifest["id"])
        entry = on_disk["files"][0]
        for key in ("path", "type", "size", "mode", "mtime", "chunks"):
            self.assertIn(key, entry)
        self.assertEqual(len(entry["chunks"]), 3)  # ceil(40/16)
        leftovers = [p for p in self.repo.rglob("*") if p.name.startswith(".tmp-")]
        self.assertEqual(leftovers, [])

    def test_latest_and_prefix_resolution(self):
        write(self.src / "a.txt", b"one")
        first = self.backup()
        write(self.src / "a.txt", b"two")
        second = self.backup()
        self.assertEqual(load_snapshot(self.store, "latest")["id"], second["id"])
        self.assertEqual(load_snapshot(self.store, first["id"][:20])["id"], first["id"])
        self.assertEqual([s["id"] for s in list_snapshots(self.store)],
                         [first["id"], second["id"]])
        with self.assertRaises(BackupError):
            load_snapshot(self.store, "does-not-exist")


class TestDedup(BackupForgeTestCase):
    def test_second_identical_backup_adds_no_chunks(self):
        write(self.src / "big.bin", os.urandom(500))
        write(self.src / "notes.txt", b"same same")
        first = self.backup()
        chunks_after_first = len(list(self.store.iter_chunk_ids()))
        self.assertGreater(first["new_chunks"], 0)

        second = self.backup()
        self.assertEqual(second["new_chunks"], 0)
        self.assertEqual(second["new_bytes"], 0)
        self.assertEqual(len(list(self.store.iter_chunk_ids())), chunks_after_first)
        stats = self.store.stats()
        self.assertEqual(stats["snapshots"], 2)
        self.assertGreater(stats["dedup_ratio"], 1.5)

    def test_partially_changed_file_adds_only_changed_chunk(self):
        data = bytearray(b"A" * 160)  # 10 chunks of 16
        write(self.src / "data.bin", bytes(data))
        self.backup()
        data[50] = ord("B")  # inside chunk index 3 only
        write(self.src / "data.bin", bytes(data))
        second = self.backup()
        self.assertEqual(second["new_chunks"], 1)
        self.assertEqual(second["new_bytes"], CHUNK)

    def test_identical_files_share_chunks_within_snapshot(self):
        payload = os.urandom(100)
        write(self.src / "one.bin", payload)
        write(self.src / "copy/two.bin", payload)
        manifest = self.backup()
        # ceil(100/16) = 7 unique chunks, stored once despite two files.
        self.assertEqual(manifest["new_chunks"], 7)
        self.assertEqual(len(list(self.store.iter_chunk_ids())), 7)


class TestVerifyAndCorruption(BackupForgeTestCase):
    def _backup_one_file(self):
        write(self.src / "a.txt", b"important data here!!")
        return self.backup()

    def _first_chunk_path(self, manifest):
        chunk_id = manifest["files"][0]["chunks"][0]
        return chunk_id, self.store.chunk_path(chunk_id)

    def test_verify_ok(self):
        self._backup_one_file()
        report = verify(self.store)
        self.assertTrue(report["ok"])
        self.assertGreater(report["checked"], 0)

    def test_corrupt_chunk_detected_and_restore_fails(self):
        manifest = self._backup_one_file()
        chunk_id, path = self._first_chunk_path(manifest)
        raw = bytearray(path.read_bytes())
        raw[0] ^= 0xFF
        path.write_bytes(bytes(raw))

        report = verify(self.store)
        self.assertFalse(report["ok"])
        self.assertEqual(report["corrupt"], [chunk_id])
        with self.assertRaises(CorruptChunkError):
            restore_snapshot(self.store, manifest["id"], self.base / "out")
        # No half-written file is left behind.
        self.assertFalse((self.base / "out" / "a.txt").exists())

    def test_missing_chunk_detected_and_restore_fails(self):
        manifest = self._backup_one_file()
        chunk_id, path = self._first_chunk_path(manifest)
        path.unlink()

        report = verify(self.store)
        self.assertFalse(report["ok"])
        self.assertEqual(report["missing"], [chunk_id])
        with self.assertRaises(MissingChunkError):
            restore_snapshot(self.store, manifest["id"], self.base / "out")


class TestPruneAndRetention(BackupForgeTestCase):
    def test_prune_keep_last_deletes_old_and_unreferenced_only(self):
        write(self.src / "shared.txt", b"shared-content")
        write(self.src / "old-only.txt", b"only in the first snapshot")
        first = self.backup()
        (self.src / "old-only.txt").unlink()
        write(self.src / "new.txt", b"brand new")
        second = self.backup()
        write(self.src / "new.txt", b"brand new v2")
        third = self.backup()

        report = prune(self.store, keep_last=1)
        self.assertEqual(report["kept_snapshots"], [third["id"]])
        self.assertEqual(sorted(report["removed_snapshots"]),
                         sorted([first["id"], second["id"]]))
        self.assertGreater(report["deleted_chunks"], 0)
        self.assertGreater(report["freed_bytes"], 0)

        # Kept snapshot still restores; shared chunks survived the GC.
        dest = self.base / "out"
        restore_snapshot(self.store, third["id"], dest)
        self.assertEqual((dest / "shared.txt").read_bytes(), b"shared-content")
        self.assertEqual((dest / "new.txt").read_bytes(), b"brand new v2")
        self.assertTrue(verify(self.store)["ok"])
        self.assertEqual(len(list_snapshots(self.store)), 1)

    def test_prune_dry_run_deletes_nothing(self):
        write(self.src / "a.txt", b"v1")
        self.backup()
        write(self.src / "a.txt", b"v2")
        self.backup()
        chunks_before = len(list(self.store.iter_chunk_ids()))
        report = prune(self.store, keep_last=1, dry_run=True)
        self.assertEqual(len(report["removed_snapshots"]), 1)
        self.assertEqual(len(list_snapshots(self.store)), 2)
        self.assertEqual(len(list(self.store.iter_chunk_ids())), chunks_before)

    def test_prune_requires_a_rule(self):
        with self.assertRaises(BackupError):
            prune(self.store)

    @staticmethod
    def _fake_snapshots(specs):
        """specs: list of (id, datetime) -> manifest-like dicts."""
        return [{"id": sid, "created_at": dt.isoformat()} for sid, dt in specs]

    def test_retention_daily_keeps_latest_per_day(self):
        base = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
        snaps = self._fake_snapshots([
            ("d1-morning", base),
            ("d1-evening", base + timedelta(hours=9)),
            ("d2", base + timedelta(days=1)),
            ("d3", base + timedelta(days=2)),
            ("d4", base + timedelta(days=3)),
        ])
        keep, expired = select_keep(snaps, keep_daily=2)
        self.assertEqual(keep, {"d3", "d4"})
        self.assertEqual({s["id"] for s in expired}, {"d1-morning", "d1-evening", "d2"})

    def test_retention_weekly_keeps_latest_per_iso_week(self):
        # 2026-11-30 is a Monday; build one snapshot per week plus extras.
        monday = datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc)
        snaps = self._fake_snapshots([
            ("w1-mon", monday),
            ("w1-fri", monday + timedelta(days=4)),
            ("w2", monday + timedelta(weeks=1)),
            ("w3", monday + timedelta(weeks=2)),
            ("w4", monday + timedelta(weeks=3)),
        ])
        keep, _ = select_keep(snaps, keep_weekly=2)
        self.assertEqual(keep, {"w3", "w4"})

    def test_retention_rules_union(self):
        base = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
        snaps = self._fake_snapshots(
            [(f"s{i}", base + timedelta(days=i)) for i in range(10)]
        )
        keep, _ = select_keep(snaps, keep_last=1, keep_daily=3)
        self.assertEqual(keep, {"s7", "s8", "s9"})
        keep, _ = select_keep(snaps, keep_last=2, keep_weekly=1)
        # keep_last gives s8,s9; latest ISO week contains s9 (and maybe s8).
        self.assertTrue({"s8", "s9"} <= keep)
        self.assertNotIn("s0", keep)


class TestSymlinksAndSafety(BackupForgeTestCase):
    def test_symlink_round_trip_not_followed(self):
        write(self.src / "real.txt", b"real content")
        (self.src / "realdir").mkdir()
        write(self.src / "realdir/inner.txt", b"inner")
        try:
            os.symlink("real.txt", self.src / "link.txt")
            os.symlink("realdir", self.src / "linkdir")
            os.symlink("/nonexistent/target", self.src / "dangling")
        except OSError as exc:  # pragma: no cover - platform without symlinks
            self.skipTest(f"symlinks unavailable: {exc}")

        manifest = self.backup()
        by_path = {e["path"]: e for e in manifest["files"]}
        self.assertEqual(by_path["link.txt"]["type"], "symlink")
        self.assertEqual(by_path["link.txt"]["link_target"], "real.txt")
        self.assertNotIn("linkdir/inner.txt", by_path)  # dir link not descended

        dest = self.base / "out"
        restore_snapshot(self.store, manifest["id"], dest)
        self.assertTrue((dest / "link.txt").is_symlink())
        self.assertEqual(os.readlink(dest / "link.txt"), "real.txt")
        self.assertEqual((dest / "link.txt").read_bytes(), b"real content")
        self.assertTrue((dest / "linkdir").is_symlink())
        self.assertEqual(os.readlink(dest / "dangling"), "/nonexistent/target")

    def test_restore_into_nonempty_dest_requires_force(self):
        write(self.src / "a.txt", b"new version")
        manifest = self.backup()
        dest = self.base / "out"
        write(dest / "a.txt", b"old version")
        write(dest / "unrelated.txt", b"keep me")
        with self.assertRaises(BackupError):
            restore_snapshot(self.store, manifest["id"], dest)
        restore_snapshot(self.store, manifest["id"], dest, force=True)
        self.assertEqual((dest / "a.txt").read_bytes(), b"new version")
        self.assertEqual((dest / "unrelated.txt").read_bytes(), b"keep me")

    def test_backup_source_inside_repo_refused(self):
        inside = self.repo / "chunks"
        with self.assertRaises(BackupError):
            create_snapshot(self.store, inside)

    def test_backup_repo_inside_source_refused(self):
        outer = self.base / "outer"
        repo2 = outer / "repo"
        outer.mkdir()
        write(outer / "file.txt", b"data")
        store2 = ChunkStore.init(repo2, chunk_size=CHUNK)
        with self.assertRaises(BackupError):
            create_snapshot(store2, outer)

    def test_traversal_manifest_rejected(self):
        write(self.src / "a.txt", b"ok")
        manifest = self.backup()
        for evil_path in ("../evil.txt", "sub/../../evil.txt", "/tmp/evil.txt"):
            with self.subTest(evil_path=evil_path):
                forged = dict(manifest)
                forged["files"] = [{
                    "path": evil_path, "type": "file", "size": 0,
                    "mode": 0o644, "mtime": 0, "chunks": [],
                }]
                manifest_path = self.repo / "snapshots" / f"{manifest['id']}.json"
                manifest_path.write_text(json.dumps(forged))
                dest = self.base / "out"
                with self.assertRaises(BackupError):
                    restore_snapshot(self.store, manifest["id"], dest)
                self.assertFalse((self.base / "evil.txt").exists())

    def test_entry_under_symlink_rejected(self):
        write(self.src / "a.txt", b"ok")
        manifest = self.backup()
        forged = dict(manifest)
        forged["files"] = [
            {"path": "link", "type": "symlink", "link_target": str(self.base), "mtime": 0},
            {"path": "link/evil.txt", "type": "file", "size": 0,
             "mode": 0o644, "mtime": 0, "chunks": []},
        ]
        (self.repo / "snapshots" / f"{manifest['id']}.json").write_text(json.dumps(forged))
        with self.assertRaises(BackupError):
            restore_snapshot(self.store, manifest["id"], self.base / "out")
        self.assertFalse((self.base / "evil.txt").exists())


class TestCLI(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.base = Path(self._tmp.name)
        self.repo = str(self.base / "repo")
        self.src = self.base / "src"
        write(self.src / "hello.txt", b"hello backup-forge" * 4)

    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def test_cli_full_smoke(self):
        code, out, _ = self.run_cli("init", self.repo, "--chunk-size", "16")
        self.assertEqual(code, 0, out)

        code, out, _ = self.run_cli("backup", self.repo, str(self.src), "--label", "smoke")
        self.assertEqual(code, 0, out)
        self.assertIn("snapshot ", out)
        self.assertIn("new chunks", out)

        code, out, _ = self.run_cli("list", self.repo)
        self.assertEqual(code, 0)
        self.assertIn("[smoke]", out)

        code, out, _ = self.run_cli("verify", self.repo)
        self.assertEqual(code, 0)
        self.assertIn("verify OK", out)

        code, out, _ = self.run_cli("stats", self.repo)
        self.assertEqual(code, 0)
        self.assertIn("dedup ratio", out)

        dest = self.base / "restored"
        code, out, _ = self.run_cli("restore", self.repo, "latest", str(dest))
        self.assertEqual(code, 0, out)
        self.assertEqual((dest / "hello.txt").read_bytes(), b"hello backup-forge" * 4)

        # Second backup + prune via CLI.
        write(self.src / "hello.txt", b"changed")
        self.assertEqual(self.run_cli("backup", self.repo, str(self.src))[0], 0)
        code, out, _ = self.run_cli("prune", self.repo, "--keep-last", "1", "--dry-run")
        self.assertEqual(code, 0)
        self.assertIn("would remove", out)
        code, out, _ = self.run_cli("prune", self.repo, "--keep-last", "1")
        self.assertEqual(code, 0)
        self.assertIn("freed", out)
        code, out, _ = self.run_cli("list", self.repo)
        self.assertEqual(len(out.strip().splitlines()), 1)

    def test_cli_verify_corrupt_exits_nonzero(self):
        self.assertEqual(self.run_cli("init", self.repo, "--chunk-size", "16")[0], 0)
        self.assertEqual(self.run_cli("backup", self.repo, str(self.src))[0], 0)
        store = ChunkStore.open(self.repo)
        chunk_id = next(store.iter_chunk_ids())
        path = store.chunk_path(chunk_id)
        path.write_bytes(b"X" * path.stat().st_size)
        code, out, err = self.run_cli("verify", self.repo)
        self.assertEqual(code, 1)
        self.assertIn("CORRUPT", out)

    def test_cli_errors_exit_nonzero(self):
        code, _, err = self.run_cli("list", str(self.base / "missing-repo"))
        self.assertEqual(code, 1)
        self.assertIn("error:", err)
        self.assertEqual(self.run_cli("init", self.repo)[0], 0)
        # prune without a retention rule
        code, _, _ = self.run_cli("prune", self.repo)
        self.assertEqual(code, 1)
        # restore into non-empty dest without --force
        self.assertEqual(self.run_cli("backup", self.repo, str(self.src))[0], 0)
        dest = self.base / "busy"
        write(dest / "existing.txt", b"here")
        code, _, _ = self.run_cli("restore", self.repo, "latest", str(dest))
        self.assertEqual(code, 1)
        code, _, _ = self.run_cli("restore", self.repo, "latest", str(dest), "--force")
        self.assertEqual(code, 0)


if __name__ == "__main__":
    unittest.main()

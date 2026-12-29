"""Windows fixtures for the installed runner and failed-run recovery."""

import hashlib
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import failed_run_recovery as recovery
import install_workflow as installer


class InstallerTests(unittest.TestCase):
    def test_upgrade_and_repeat(self):
        suffix = "\n\ndef reconcile_one(conn, row):\n    pass\n"
        for previous in (installer.UPSTREAM_SCRATCH, installer.PREVIOUS_SCRATCH):
            updated = installer.patch_scratch_cleanup(previous + suffix)
            self.assertEqual(updated, installer.RUNNER_SCRATCH + suffix)
            self.assertEqual(installer.patch_scratch_cleanup(updated), updated)
            with self.assertRaisesRegex(ValueError, "source changed"):
                installer.patch_scratch_cleanup(previous.replace("marker.exists()", "other()") + suffix)


@unittest.skipUnless(os.name == "nt", "Windows file attributes and junctions")
class ScratchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="tf-scratch-")
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.run = "b" * 32
        self.path = self.base / self.run
        self.path.mkdir()
        self.marker = self.path / recovery.MARKER_NAME
        self.marker.write_bytes(self.run.encode())

    def clean(self):
        return recovery.remove_run_scratch(self.path, self.run, self.base)

    def test_pinned_directory_checks_full_width_identity(self):
        import _winapi

        info = self.path.lstat()
        handle, _ = recovery._open_pinned_dir(self.path, info, self.path.resolve())
        _winapi.CloseHandle(handle)
        for field, bit in (("st_dev", 32), ("st_ino", 64)):
            changed = SimpleNamespace(st_dev=info.st_dev, st_ino=info.st_ino)
            setattr(changed, field, getattr(changed, field) ^ (1 << bit))
            with self.subTest(field=field), self.assertRaisesRegex(PermissionError, "identity_changed"):
                recovery._open_pinned_dir(self.path, changed, self.path.resolve())

    def readonly(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"owned")
        path.chmod(stat.S_IREAD)
        self.assertTrue(path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY)
        return path

    def test_top_level_and_deep_readonly_files(self):
        self.readonly(self.path / "top")
        self.readonly(self.path.joinpath(*(["nested-file"] * 23), "leaf"))
        self.assertTrue(self.clean())
        self.assertFalse(self.path.exists())
        self.assertTrue(self.clean())

    def test_installed_runner_deletes_real_git_object(self):
        skill = Path(os.environ.get("TASK_FOREST_TEST_SKILL", Path(__file__).resolve().parents[1] / "skills/task-forest"))
        scripts = self.base / "skill/scripts"
        scripts.mkdir(parents=True)
        for item in (skill / "scripts").glob("task_forest*.py"):
            shutil.copy2(item, scripts / item.name)
        installer.install(scripts.parent, self.base / "backup")
        for name, content in installer.patched_sources(scripts.parent).items():
            self.assertEqual((scripts.parent / name).read_text(encoding="utf-8"), content, name)
        repo = self.path / "repo"
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        oid = subprocess.check_output(["git", "-C", str(repo), "hash-object", "-w", "--stdin"],
                                      input=b"scratch fixture").decode().strip()
        obj = repo / ".git/objects" / oid[:2] / oid[2:]
        obj.chmod(stat.S_IREAD)
        self.assertEqual(obj.lstat().st_nlink, 1)
        with self.assertRaises(PermissionError):
            obj.unlink()
        subprocess.run([sys.executable, "-B", "-X", "utf8", "-c",
                        "from pathlib import Path; import sys, task_forest_resources as runner; "
                        "p = Path(sys.argv[1]); assert runner.remove_owned_scratch(p, p.name, p.parent)",
                        str(self.path)], cwd=scripts, check=True)
        self.assertFalse(self.path.exists())

    def test_mismatched_and_missing_marker_or_base(self):
        payload = self.readonly(self.path / "preserved")
        self.assertFalse(recovery.remove_run_scratch(self.path, self.run, self.base.parent))
        self.assertFalse(recovery.remove_run_scratch(self.path, "other", self.base))
        for wrong in (b"other", b"\xff"):
            self.marker.write_bytes(wrong)
            self.assertFalse(self.clean())
        self.marker.unlink()
        self.assertFalse(self.clean())
        self.assertEqual(payload.read_bytes(), b"owned")

    def test_readonly_hardlink_and_linked_marker(self):
        outside = self.readonly(self.base / "outside")
        linked = self.path / "linked"
        os.link(outside, linked)
        self.assertFalse(self.clean())
        self.assertTrue(outside.stat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY)
        self.assertTrue(self.marker.exists())
        outside.chmod(stat.S_IWRITE)
        linked.unlink()
        os.link(self.marker, self.base / "marker-copy")
        self.assertFalse(self.clean())
        self.assertTrue(self.marker.exists())

    def test_junction_target_survives_and_root_junction_is_rejected(self):
        import _winapi
        target = self.base / "outside"
        payload = self.readonly(target / "untouched")
        nested = self.path / "nested"
        nested.mkdir()
        _winapi.CreateJunction(str(target), str(nested / "junction"))
        self.assertTrue(self.clean())
        _winapi.CreateJunction(str(target), str(self.path))
        try:
            (target / recovery.MARKER_NAME).write_text(self.run)
            self.assertFalse(self.clean())
            self.assertTrue(payload.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY)
            self.assertEqual(payload.read_bytes(), b"owned")
        finally:
            self.path.rmdir()

    def test_locked_file_keeps_marker_and_readonly_attribute(self):
        held = self.readonly(self.path / "locked")
        with held.open("rb"):
            self.assertFalse(self.clean())
            self.assertEqual(self.marker.read_text(), self.run)
            self.assertTrue(held.stat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY)
        self.assertTrue(self.clean())

    def test_refuses_reparse_base_and_outside_retry(self):
        import _winapi
        parent = self.base / "alias"
        outside = self.readonly(self.base / "outside")
        _winapi.CreateJunction(str(self.base), str(parent))
        try:
            self.assertFalse(recovery.remove_run_scratch(parent / self.run, self.run, parent))
        finally:
            parent.rmdir()
        with self.assertRaises(PermissionError) as caught:
            outside.unlink()
        with self.assertRaises(PermissionError):
            recovery._delete_readonly_file(outside, self.path, caught.exception)
        self.assertTrue(outside.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_READONLY)
        self.assertTrue(self.marker.exists())

    def test_other_permission_error_keeps_ownership(self):
        payload = self.path / "preserved"
        payload.write_text("data")
        with patch.object(Path, "unlink", side_effect=PermissionError("denied")):
            self.assertFalse(self.clean())
        self.assertEqual(self.marker.read_text(), self.run)
        self.assertEqual(payload.read_text(), "data")

    def test_failed_final_rmdir_restores_exact_marker(self):
        self.marker.write_bytes(self.run.encode() + b"\r\n")
        original = self.marker.read_bytes()
        with patch.object(Path, "rmdir", side_effect=PermissionError("held")):
            self.assertFalse(self.clean())
        self.assertEqual(self.marker.read_bytes(), original)
        self.assertTrue(self.clean())

    def test_recovery_checks_frozen_marker_before_deletion(self):
        self.readonly(self.path / "nested" / "blob")
        digest = hashlib.sha256(self.marker.read_bytes()).hexdigest()
        self.assertFalse(recovery._remove_owned_scratch(self.path, self.marker, self.run, "0" * 64))
        self.assertTrue(recovery._remove_owned_scratch(self.path, self.marker, self.run, digest))


if __name__ == "__main__":
    unittest.main()

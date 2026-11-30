#!/usr/bin/env python3
"""Exercise real source merges, patch retention, and conflict/downgrade failures."""

import pathlib
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("prepare-upstream.sh").resolve()


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True, stderr=subprocess.STDOUT).strip()


class MaintenanceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = pathlib.Path(self.tmp.name)
        self.upstream = root / "upstream"
        self.fork = root / "fork"
        git(root, "init", str(self.upstream))
        self.identity(self.upstream)
        (self.upstream / "source").write_text("upstream one\n")
        (self.upstream / ".github/workflows").mkdir(parents=True)
        (self.upstream / ".github/workflows/release.yml").write_text("original workflow\n")
        git(self.upstream, "add", ".")
        git(self.upstream, "commit", "-m", "upstream one")
        git(self.upstream, "tag", "v1.0.0")
        git(root, "clone", str(self.upstream), str(self.fork))
        self.identity(self.fork)
        (self.fork / "patch").write_text("fork functionality\n")
        (self.fork / "UPSTREAM_VERSION").write_text("v1.0.0\n")
        (self.fork / "FORK_VERSION").write_text("v1.0.0-ss.2\n")
        git(self.fork, "add", ".")
        git(self.fork, "commit", "-m", "fork patch")
        self.patch_commit = git(self.fork, "rev-parse", "HEAD")
        (self.upstream / "source").write_text("upstream two\n")
        (self.upstream / ".github/workflows/release.yml").write_text("upstream publishing changes\n")
        (self.upstream / ".github/workflows/new.yml").write_text("new upstream publishing\n")
        git(self.upstream, "add", ".")
        git(self.upstream, "commit", "-am", "upstream two")
        git(self.upstream, "tag", "v1.1.0")

    def identity(self, repo):
        git(repo, "config", "user.name", "Maintenance Test")
        git(repo, "config", "user.email", "test@example.invalid")
        git(repo, "config", "commit.gpgsign", "false")

    def run_update(self, version):
        return subprocess.run(["bash", str(SCRIPT), version, str(self.upstream)], cwd=self.fork, text=True, capture_output=True)

    def test_merge_retains_patches_and_imports_source(self):
        result = self.run_update("v1.1.0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.fork / "source").read_text(), "upstream two\n")
        self.assertEqual((self.fork / "patch").read_text(), "fork functionality\n")
        self.assertEqual((self.fork / ".github/workflows/release.yml").read_text(), "original workflow\n")
        self.assertFalse((self.fork / ".github/workflows/new.yml").exists())
        self.assertEqual((self.fork / "FORK_VERSION").read_text(), "v1.1.0-ss.1\n")
        git(self.fork, "merge-base", "--is-ancestor", self.patch_commit, "HEAD")
        git(self.fork, "merge-base", "--is-ancestor", git(self.upstream, "rev-parse", "HEAD"), "HEAD")
        head = git(self.fork, "rev-parse", "HEAD")
        self.assertEqual(self.run_update("v1.1.0").returncode, 0)
        self.assertEqual(git(self.fork, "rev-parse", "HEAD"), head)
        self.assertNotEqual(self.run_update("v1.0.0").returncode, 0)
        self.assertNotEqual(self.run_update("v1.2.0-beta.1").returncode, 0)

    def test_conflict_does_not_change_base_or_version(self):
        (self.fork / "source").write_text("patched same line\n")
        git(self.fork, "commit", "-am", "conflicting patch")
        head = git(self.fork, "rev-parse", "HEAD")
        result = self.run_update("v1.1.0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("conflicts with the fork", result.stderr)
        self.assertEqual(git(self.fork, "rev-parse", "HEAD"), head)
        self.assertEqual(git(self.fork, "status", "--porcelain"), "")
        self.assertEqual((self.fork / "UPSTREAM_VERSION").read_text(), "v1.0.0\n")


if __name__ == "__main__":
    unittest.main()

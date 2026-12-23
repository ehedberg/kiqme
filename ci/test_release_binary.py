"""Check archive layout and release invariants without publishing."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

import release_binary as release
from smoke_binary import check_version


class BinaryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.tag = "v1.2.3-rc.1"

    @patch("smoke_binary.subprocess.check_output", return_value="kiqme 1.2.3-rc.1\n")
    def test_release_version(self, run):
        check_version("kiqme", None)
        run.assert_not_called()
        check_version("kiqme", self.tag)
        run.assert_called_once_with(["kiqme", "--version"], text=True, timeout=10)
        with self.assertRaisesRegex(ValueError, "binary reports kiqme 1.2.3-rc.1"):
            check_version("kiqme", "v1.2.3")

    def test_archive(self):
        for target in release.TARGETS:
            with self.subTest(target=target):
                def build():
                    return release.package(self.directory, self.tag, target, Path("Cargo.toml"))

                path = build()
                self.assertEqual(path.read_bytes(), build().read_bytes())
                root = path.name.removesuffix(".tar.gz")
                with tarfile.open(path) as archive:
                    self.assertEqual(archive.getnames(), [
                        f"{root}/{item}" for item in
                        ("kiqme", "LICENSE", "kiqme.toml.example", "README.md")
                    ])
                    self.assertEqual(archive.getmember(f"{root}/kiqme").mode, 0o755)
                    readme = archive.extractfile(f"{root}/README.md").read().decode()
                    self.assertIn(f"/blob/{self.tag}/docs/operations.md", readme)
                    self.assertNotIn("@TAG@", readme)
                    for cmd in ("mkdir -p -m 700 ../kiqme-data",
                                "./kiqme --data ../kiqme-data/kiqme.redb",
                                "./kiqme --config kiqme.toml --check-config",
                                "./kiqme --config kiqme.toml"):
                        self.assertIn(cmd, readme.splitlines())

    def test_dry_run_without_github_credentials(self):
        output = self.directory / "dist"
        output.mkdir()
        for target in release.TARGETS:
            release.package(output, self.tag, target, Path("Cargo.toml"))
        result = subprocess.run(
            [sys.executable, Path(release.__file__).resolve(), self.tag, "--dry-run"],
            cwd=self.directory, env={"PATH": "/usr/bin:/bin"}, check=True,
            capture_output=True, text=True,
        )
        self.assertEqual(result.stdout.count(": OK"), 3)
        self.assertEqual(len(list(output.iterdir())), 4)
        self.assertTrue((output / release.CHECKSUMS).is_file())

    def test_exact_set(self):
        for invalid in ("helm-v1.0.0", "v../bad", "v1.0", "v1.0.0\n"):
            with self.assertRaises(ValueError):
                release.name(invalid, next(iter(release.TARGETS)))
        for platform in ("linux-x86_64-musl", "linux-aarch64-musl", "macos-aarch64"):
            with self.assertRaises(ValueError):
                release.prepare(self.directory, self.tag)
            (self.directory / f"kiqme-{self.tag}-{platform}.tar.gz").write_text(platform)
        manifest, *files = release.prepare(self.directory, self.tag)
        self.assertEqual(manifest, "SHA256SUMS-binaries")
        self.assertEqual((self.directory / manifest).read_text(), "".join(
            f"{hashlib.sha256((self.directory / f).read_bytes()).hexdigest()}  {f}\n"
            for f in files
        ))
        with self.assertRaises(ValueError):
            release.prepare(self.directory, self.tag)

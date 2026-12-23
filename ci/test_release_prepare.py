"""Check version edits and ensure failed verification leaves the chart alone."""
import argparse
import hashlib
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import prepare_release as release


class PreparationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.chart = self.root / "charts/kiqme/Chart.yaml"
        self.chart.parent.mkdir(parents=True)
        self.original = ("version: 0.1.1\nappVersion: v0.1.0\nannotations:\n"
                         "  kiqme.io/image-digest: sha256:" + "0" * 64 + "\n")
        self.chart.write_text(self.original)

    def test_versions(self):
        self.assertEqual(release.version("v0.2.0-rc.1"), "0.2.0-rc.1")
        for value in ("helm-v1.0.0", "0.2", "01.0.0", "1.0.0-rc-", "1.0.0-" + "x" * 120, "v1.0.0\n"):
            with self.assertRaises(argparse.ArgumentTypeError):
                release.version(value)

    @patch("prepare_release.subprocess.run")
    def test_server(self, run):
        path = self.root / "Cargo.toml"
        original = '[package]\nversion = "0.1.0"\n[dependencies.example]\nversion = "0.1.0"\n'
        path.write_text(original)
        release.server(self.root, "0.2.0")
        self.assertEqual(path.read_text(), original.replace("0.1.0", "0.2.0", 1))
        run.assert_called_once_with(["cargo", "check"], cwd=self.root, check=True)
        self.assertEqual(self.chart.read_text(), self.original)

    @patch("prepare_release.subprocess.check_output", return_value=b"index\n")
    @patch("prepare_release.subprocess.run")
    def test_chart(self, run, download):
        release.chart(self.root, "0.2.0", "0.3.0")
        digest = "sha256:" + hashlib.sha256(b"index\n").hexdigest()
        self.assertIn("v0.2.0", download.call_args.args[0])
        self.assertIn(f"oci://ghcr.io/ehedberg/kiqme@{digest}", run.call_args.args[0])
        self.assertIn("refs/tags/v0.2.0", run.call_args.args[0])
        self.assertEqual(self.chart.read_text(),
                         f"version: 0.3.0\nappVersion: v0.2.0\nannotations:\n"
                         f"  kiqme.io/image-digest: {digest}\n")

    @patch("prepare_release.subprocess.check_output", return_value=b"index")
    @patch("prepare_release.subprocess.run", side_effect=subprocess.CalledProcessError(1, "gh"))
    def test_failed_attestation(self, run, download):
        with self.assertRaises(subprocess.CalledProcessError):
            release.chart(self.root, "0.2.0", "0.2.0")
        self.assertEqual(self.chart.read_text(), self.original)

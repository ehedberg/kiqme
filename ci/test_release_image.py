"""Exercise publication without registry credentials or a real release."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import release_image as release


class PublicationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.assets = {}
        self.starters = set()
        self.ids = {}
        self.corrupt_tag = None
        self.tags = {}
        self.signed = []
        self.image = "ghcr.io/example/kiqme"
        self.tag = self.image + ":v1.0.0"
        self.sources = {}
        self.descriptors = []
        for arch in release.ARCHES:
            data = json.dumps({"arch": arch}).encode()
            digest = "sha256:" + release.sha256(data)
            self.sources[self.image + "@" + digest] = data
            self.descriptors.append({
                "platform": {"os": "linux", "architecture": arch},
                "digest": digest,
            })
            (self.root / f"digest-{arch}").write_text(digest)
            (self.root / f"kiqme-{arch}.spdx.json").write_text('{"spdxVersion":"SPDX-2.3"}')
        runner = patch.object(release, "run", side_effect=self.run_command)
        runner.start()
        self.addCleanup(runner.stop)

    def run_command(self, *args):
        index = json.dumps({"manifests": self.descriptors}).encode()
        if args[:2] == ("gh", "api"):
            assets = [
                dict(id=self.ids.setdefault(n, len(self.ids) + 1), name=n, size=len(data),
                     state="starter" if n in self.starters else "uploaded")
                for n, data in self.assets.items()
            ]
            if "/tags/" in args[-1]:
                return json.dumps({"assets": assets})
            asset_id = int(args[-1].split("/")[-1])
            asset = next(a for a in assets if a["id"] == asset_id)
            if args[2:4] == ("--method", "DELETE"):
                self.starters.remove(asset["name"])
                del self.assets[asset["name"]]
                return
            return json.dumps(asset)
        if args[:3] == ("gh", "release", "download"):
            return self.assets[args[args.index("-p") + 1]]
        if args[:3] == ("gh", "release", "upload"):
            for path in map(Path, args[6:]):
                self.assertNotIn(path.name, self.assets)
                self.assets[path.name] = path.read_bytes()
            return
        if args[:3] == ("cosign", "sign", "--yes"):
            self.signed.append(args[-1])
            return
        self.assertEqual(args[:3], ("docker", "buildx", "imagetools"))
        if args[3] == "inspect":
            if args[-1] == self.corrupt_tag:
                return b"unexpected registry bytes"
            return (self.sources if "@" in args[-1] else self.tags)[args[-1]]
        self.assertEqual(args[3], "create")
        if "--dry-run" in args:
            return index + b"\n"
        tag = args[args.index("-t") + 1]
        if tag != self.tag:
            self.assertIn("--prefer-index=false", args)
        self.tags[tag] = index if tag == self.tag else self.sources[args[-1]]

    def publish(self):
        return release.publish(self.root, self.tag, "v1.0.0", "example/kiqme")

    def test_binary_retry_preserves_image_checksums(self):
        manifest = "SHA256SUMS-binaries"
        files = ["one.tar.gz", "two.tar.gz", manifest]
        for name in files:
            (self.root / name).write_bytes(name.encode())
        self.assets["SHA256SUMS"] = b"image"
        self.assets["one.tar.gz"] = b"one.tar.gz"
        for _ in range(2):
            release.upload_missing(self.root, files, "v1.0.0", "example/kiqme", manifest)
        self.assertEqual(list(self.assets), ["SHA256SUMS", "one.tar.gz", manifest, "two.tar.gz"])
        self.assertEqual(self.assets["SHA256SUMS"], b"image")
        self.assets[manifest] = b"conflict"
        with self.assertRaisesRegex(ValueError, "conflicting"):
            release.upload_missing(self.root, files, "v1.0.0", "example/kiqme", manifest)

    def test_interrupted_upload_leaves_tags_untouched(self):
        original = self.run_command

        def interrupt(*args):
            if args[:3] == ("gh", "release", "upload") and len(args) > 7:
                original(*args[:7])
                raise ConnectionError("interrupted upload")
            return original(*args)

        with patch.object(release, "run", side_effect=interrupt):
            with self.assertRaises(ConnectionError):
                self.publish()
        self.assertEqual(set(self.assets), {release.CHECKSUMS, release.INDEX})
        self.assertFalse(self.tags)
        self.publish()
        self.assertEqual(len(self.assets), 6)
        self.assertEqual(len(self.tags), 3)

    def test_partial_and_complete_retries(self):
        image, digest = self.publish()
        self.assertEqual(self.signed, [*self.sources, image + "@" + digest])
        self.assertEqual(self.assets[release.INDEX], self.tags[self.tag])
        expected = {
            "kiqme.index.json", "kiqme-amd64.manifest.json", "kiqme-arm64.manifest.json",
            "kiqme-amd64.spdx.json", "kiqme-arm64.spdx.json",
        }
        self.assertEqual(set(self.assets), expected | {"SHA256SUMS"})
        lines = self.assets[release.CHECKSUMS].decode().splitlines()
        self.assertCountEqual([line.split()[1] for line in lines], expected)
        for line in lines:
            checksum, name = line.split()
            self.assertEqual(release.sha256(self.assets[name]), checksum)
        complete = self.assets.copy()
        self.assertEqual(next(iter(complete)), release.CHECKSUMS)
        del self.assets["kiqme-amd64.spdx.json"]
        self.publish()
        self.publish()
        self.assertEqual(self.assets, complete)

    def test_zero_byte_starter_is_replaced(self):
        self.assets = {release.CHECKSUMS: b"", release.INDEX: b""}
        self.starters.update(self.assets)
        self.publish()
        self.assertFalse(self.starters)
        self.assertTrue(self.assets[release.CHECKSUMS])

    def test_completed_upload_is_preserved_on_recheck(self):
        self.assets[release.INDEX] = b""
        self.starters.add(release.INDEX)

        def finish_upload(*args):
            if args[:2] == ("gh", "api") and "/assets/" in args[-1]:
                self.starters.clear()
                self.assets[release.INDEX] = b"completed"
            return self.run_command(*args)

        with patch.object(release, "run", side_effect=finish_upload):
            with self.assertRaisesRegex(ValueError, "changed during retry"):
                self.publish()
        self.assertEqual(self.assets, {release.INDEX: b"completed"})
        self.assertFalse(self.tags)

    def test_conflict_preserves_placeholder(self):
        self.assets = {release.CHECKSUMS: b"", release.INDEX: b"old"}
        self.starters.add(release.CHECKSUMS)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.publish()
        self.assertIn(release.CHECKSUMS, self.starters)
        self.assertFalse(self.tags)

    def test_nonempty_starter_is_preserved(self):
        self.assets[release.INDEX] = b"partial"
        self.starters.add(release.INDEX)
        with self.assertRaisesRegex(ValueError, "unexpected release asset state"):
            self.publish()
        self.assertEqual(self.assets[release.INDEX], b"partial")

    def test_wrong_published_manifest_prevents_signing(self):
        self.corrupt_tag = self.tag + "-arm64"
        with self.assertRaisesRegex(ValueError, "published tag digest mismatch"):
            self.publish()
        self.assertFalse(self.signed)

    def test_wrong_published_index_prevents_signing(self):
        self.corrupt_tag = self.tag
        with self.assertRaisesRegex(ValueError, "published index differs"):
            self.publish()
        self.assertFalse(self.signed)

    def test_conflict_before_any_upload_or_tag(self):
        self.assets[release.INDEX] = b"old index"
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.publish()
        self.assertEqual(self.assets, {release.INDEX: b"old index"})
        self.assertFalse(self.tags)

    def test_rebuild_after_checksum_upload(self):
        self.publish()
        self.assets = {release.CHECKSUMS: self.assets[release.CHECKSUMS]}
        self.tags.clear()
        (self.root / "kiqme-amd64.spdx.json").write_text('{"spdxVersion":"SPDX-2.3"}\n')
        with self.assertRaisesRegex(ValueError, "SHA256SUMS"):
            self.publish()
        self.assertFalse(self.tags)

    def test_digest_mismatch(self):
        self.sources[next(iter(self.sources))] = b"wrong"
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.publish()
        self.assertFalse(self.assets)

    def test_swapped_platforms(self):
        for item, arch in zip(self.descriptors, reversed(release.ARCHES)):
            item["platform"]["architecture"] = arch
        with self.assertRaisesRegex(ValueError, "tested platforms"):
            self.publish()
        self.assertFalse(self.assets)

    def test_missing_sbom(self):
        (self.root / "kiqme-arm64.spdx.json").unlink()
        with self.assertRaises(FileNotFoundError):
            self.publish()
        self.assertFalse(self.assets)

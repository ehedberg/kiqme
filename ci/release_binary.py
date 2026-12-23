"""Package native binaries and publish a complete, tested release set."""
import argparse
import gzip
import hashlib
import io
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile

from release_image import upload_missing

TARGETS = {
    "x86_64-unknown-linux-musl": "linux-x86_64-musl",
    "aarch64-unknown-linux-musl": "linux-aarch64-musl",
    "aarch64-apple-darwin": "macos-aarch64",
}
CHECKSUMS = "SHA256SUMS-binaries"
FILES = ("kiqme", "LICENSE", "kiqme.toml.example", "README.md")


def name(tag, target):
    if len(tag) > 120 or not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?", tag):
        raise ValueError("invalid release tag")
    return f"kiqme-{tag}-{TARGETS[target]}"


def package(directory, tag, target, binary):
    root = name(tag, target)
    directory.mkdir(exist_ok=True)
    path = directory / f"{root}.tar.gz"
    readme = Path("ci/binary-readme.md").read_text().replace("@TAG@", tag)
    with gzip.GzipFile(str(path), "wb", mtime=0) as stream:
        with tarfile.open(fileobj=stream, mode="w") as archive:
            for filename in FILES:
                if filename == "README.md":
                    data = readme.encode()
                else:
                    data = (binary if filename == "kiqme" else Path(filename)).read_bytes()
                info = tarfile.TarInfo(f"{root}/{filename}")
                info.size = len(data)
                info.mode = 0o755 if filename == "kiqme" else 0o644
                archive.addfile(info, io.BytesIO(data))
    return path


def prepare(directory, tag):
    files = sorted(f"{name(tag, target)}.tar.gz" for target in TARGETS)
    if sorted(p.name for p in directory.iterdir()) != files:
        raise ValueError("unexpected or missing binary archives")
    lines = []
    for filename in files:
        digest = hashlib.sha256((directory / filename).read_bytes()).hexdigest()
        lines.append(f"{digest}  {filename}\n")
    (directory / CHECKSUMS).write_text("".join(lines))
    verifier = ["sha256sum", "--strict"] if shutil.which("sha256sum") else ["shasum", "-a", "256"]
    subprocess.run([*verifier, "-c", CHECKSUMS], cwd=directory, check=True)
    return [CHECKSUMS, *files]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--target", choices=TARGETS)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    output = Path("dist")
    if args.target:
        from smoke_binary import smoke

        binary = Path("target") / args.target / "release/kiqme"
        archive = package(output, args.tag, args.target, binary)
        release_tag = args.tag if os.environ.get("GITHUB_EVENT_NAME") == "release" else None
        smoke(archive, args.target, FILES, release_tag)
    else:
        files = prepare(output, args.tag)
        if args.publish:
            upload_missing(output, files, args.tag, os.environ["GITHUB_REPOSITORY"], CHECKSUMS)

"""Prepare local server or chart version changes without publishing."""
import argparse
import hashlib
from pathlib import Path
import re
import subprocess

REPO = "ehedberg/kiqme"


def version(value):
    value = value.removeprefix("v")
    number = r"(?:0|[1-9][0-9]*)"
    suffix = r"(?:-[0-9A-Za-z]+(?:[.-][0-9A-Za-z]+)*)?"
    if len(value) > 119 or not re.fullmatch(rf"{number}\.{number}\.{number}{suffix}", value):
        raise argparse.ArgumentTypeError("expected a version such as 0.2.0 or v0.2.0-rc.1")
    return value


def replace_field(text, pattern, replacement):
    updated, count = re.subn(pattern, replacement, text, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"expected one matching field for {pattern}")
    return updated


def server(root, release):
    manifest = root / "Cargo.toml"
    package, separator, rest = manifest.read_text().partition("\n[")
    if not package.startswith("[package]\n") or not separator:
        raise ValueError("unexpected Cargo.toml layout")
    package = replace_field(package, r'^version = "[^"]+"$', f'version = "{release}"')
    manifest.write_text(package + separator + rest)
    subprocess.run(["cargo", "check"], cwd=root, check=True)
    print(f"Review Cargo.toml and Cargo.lock. After merging, publish GitHub Release v{release}.")
    print("Wait for Production image and Release binaries before preparing the chart.")


def chart(root, release, chart_version):
    tag = f"v{release}"
    path = root / "charts/kiqme/Chart.yaml"
    text = path.read_text()
    text = replace_field(text, r"^version: .+$", f"version: {chart_version}")
    text = replace_field(text, r"^appVersion: .+$", f"appVersion: {tag}")
    index = subprocess.check_output([
        "gh", "release", "download", tag, "--repo", REPO, "-p", "kiqme.index.json", "-O", "-"
    ])
    digest = "sha256:" + hashlib.sha256(index).hexdigest()
    subprocess.run([
        "gh", "attestation", "verify", f"oci://ghcr.io/{REPO}@{digest}", "--repo", REPO,
        "--signer-workflow", f"{REPO}/.github/workflows/image.yml", "--source-ref", f"refs/tags/{tag}"
    ], check=True)
    text = replace_field(text, r"^  kiqme\.io/image-digest: sha256:[a-f0-9]{64}$",
                         f"  kiqme.io/image-digest: {digest}")
    path.write_text(text)
    print(f"Review charts/kiqme/Chart.yaml. After merging, push tag helm-v{chart_version}.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    stages = parser.add_subparsers(required=True, dest="stage")
    stages.add_parser("server").add_argument("version", type=version)
    helm = stages.add_parser("chart")
    helm.add_argument("version", type=version, help="published server version")
    helm.add_argument("--chart-version", type=version, help="defaults to the server version")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    try:
        if args.stage == "server":
            server(root, args.version)
        else:
            chart(root, args.version, args.chart_version or args.version)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Release preparation failed: {error}\n")

"""Prepare and resume a release before changing any public image tags."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

ARCHES = ("amd64", "arm64")
INDEX = "kiqme.index.json"
CHECKSUMS = "SHA256SUMS"


def run(*args):
    return subprocess.check_output(args)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def prepare(directory, digests, index):
    descriptors = json.loads(index)["manifests"]
    actual = sorted(
        (item["platform"]["os"], item["platform"]["architecture"], item["digest"])
        for item in descriptors
    )
    if actual != [("linux", arch, digests[arch]) for arch in ARCHES]:
        raise ValueError("index does not match the tested platforms")

    (directory / INDEX).write_bytes(index)
    files = [INDEX]
    for arch in ARCHES:
        manifest = f"kiqme-{arch}.manifest.json"
        if "sha256:" + sha256((directory / manifest).read_bytes()) != digests[arch]:
            raise ValueError(f"manifest digest mismatch for {arch}")
        sbom = f"kiqme-{arch}.spdx.json"
        if json.loads((directory / sbom).read_bytes())["spdxVersion"] != "SPDX-2.3":
            raise ValueError(f"expected SPDX 2.3 for {arch} per verification instructions")
        files.extend([manifest, sbom])

    (directory / CHECKSUMS).write_text("".join(
        f"{sha256((directory / name).read_bytes())}  {name}\n" for name in files
    ))
    return [CHECKSUMS, *files]


def upload_missing(directory, files, tag, repo, checksum_name=CHECKSUMS):
    target = [tag, "--repo", repo]
    release = json.loads(run("gh", "api", f"repos/{repo}/releases/tags/{tag}"))
    existing = {asset["name"]: asset for asset in release["assets"]}
    placeholders = []
    missing = []
    for name in files:
        if name not in existing:
            missing.append(name)
            continue
        asset = existing[name]
        if asset["state"] == "starter" and asset["size"] == 0:
            placeholders.append((name, asset["id"]))
            missing.append(name)
            continue
        if asset["state"] != "uploaded":
            raise ValueError(f"unexpected release asset state: {name}")
        remote = run("gh", "release", "download", *target, "-p", name, "-O", "-")
        if remote != (directory / name).read_bytes():
            raise ValueError(f"conflicting release asset: {name}")

    # A failed upload can reserve a name. Recheck by ID after all comparisons
    # so we never delete a replacement with the same name.
    for name, asset_id in placeholders:
        endpoint = f"repos/{repo}/releases/assets/{asset_id}"
        current = json.loads(run("gh", "api", endpoint))
        if current["name"] != name or current["state"] != "starter" or current["size"] != 0:
            raise ValueError(f"release asset changed during retry: {name}")
        run("gh", "api", "--method", "DELETE", endpoint)

    # Record the whole set before a partial upload can leave ambiguous evidence.
    if checksum_name in missing:
        run("gh", "release", "upload", *target, str(directory / checksum_name))
        missing.remove(checksum_name)
    if missing:
        run("gh", "release", "upload", *target, *(str(directory / n) for n in missing))


def publish(directory, tag, release_tag, repo):
    image = tag.rsplit(":", 1)[0]
    buildx = ["docker", "buildx", "imagetools"]
    inspect = [*buildx, "inspect", "--raw"]
    digests = {}
    sources = []
    for arch in ARCHES:
        digest = (directory / f"digest-{arch}").read_text()
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
            raise ValueError(f"invalid digest for {arch}")
        digests[arch] = digest
        sources.append(f"{image}@{digest}")
        (directory / f"kiqme-{arch}.manifest.json").write_bytes(run(*inspect, sources[-1]))

    # Buildx appends a newline to dry-run output, unlike inspect --raw.
    index = run(*buildx, "create", "--dry-run", *sources).removesuffix(b"\n")
    files = prepare(directory, digests, index)
    upload_missing(directory, files, release_tag, repo)

    for arch, source in zip(ARCHES, sources):
        run(*buildx, "create", "--prefer-index=false", "-t", f"{tag}-{arch}", source)
        if "sha256:" + sha256(run(*inspect, f"{tag}-{arch}")) != digests[arch]:
            raise ValueError(f"published tag digest mismatch for {arch}")
    run(*buildx, "create", "-t", tag, *sources)
    if run(*inspect, tag) != index:
        raise ValueError("published index differs from release asset")
    index_digest = "sha256:" + sha256(index)
    for source in [*sources, f"{image}@{index_digest}"]:
        run("cosign", "sign", "--yes", source)
    return image, index_digest


if __name__ == "__main__":
    image, digest = publish(
        Path.cwd(), os.environ["TAG"], os.environ["RELEASE_TAG"], os.environ["GITHUB_REPOSITORY"]
    )
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"image={image}\ndigest={digest}", file=output)

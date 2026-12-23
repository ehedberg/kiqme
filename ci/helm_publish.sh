#!/usr/bin/env bash
# Never repush an existing chart version. Helm can give the same archive
# a different manifest digest when its filesystem timestamp changes.
set -euo pipefail
registry=${1:?registry path without the chart name}
archive=${2:?tested chart archive}
expected=${3:?tested SHA-256}
[[ $expected =~ ^[0-9a-f]{64}$ ]]
echo "$expected  $archive" | sha256sum --check --strict
chart="$registry/kiqme"
[[ $chart == ghcr.io/* ]]
repo=${chart#ghcr.io/}
version=$(helm show chart "$archive" | ruby -ryaml -e 'puts YAML.safe_load(STDIN.read).fetch("version")')
[[ ${archive##*/} == "kiqme-$version.tgz" ]]
# Helm maps SemVer build metadata to an underscore in OCI tags.
tag=${version//+/_}

scratch=$(mktemp -d)
trap 'rm -f "$scratch/manifest" "$scratch/push.log" "$scratch"/*.tgz; rmdir "$scratch"' EXIT

# Resolve the public tag as a consumer would. A generic 404 (or any other
# lookup failure) is not sufficient evidence that a version is available.
token=$(curl -fsS "https://ghcr.io/token?service=ghcr.io&scope=repository:$repo:pull" |
  jq -er '.token | strings | select(length > 0)')
status=$(curl -sS -o "$scratch/manifest" -w '%{http_code}' \
  -H "Authorization: Bearer $token" -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
  "https://ghcr.io/v2/$repo/manifests/$tag")
if [[ $status == 200 ]]; then
  digest="sha256:$(sha256sum "$scratch/manifest" | cut -d' ' -f1)"
  echo "Checking existing $chart:$tag at $digest"
elif [[ $status == 404 ]] && jq -e '[.errors[].code] == ["MANIFEST_UNKNOWN"]' "$scratch/manifest" >/dev/null; then
  helm push "$archive" "oci://$registry" 2>&1 | tee "$scratch/push.log"
  digest=$(awk '$1 == "Digest:" {print $2}' "$scratch/push.log")
else
  echo "Cannot establish whether $chart:$tag exists (HTTP $status)" >&2
  exit 1
fi
if [[ ! $digest =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "Expected one SHA-256 manifest digest" >&2
  exit 1
fi
helm pull "oci://$chart@$digest" --destination "$scratch"
if ! cmp "$archive" "$scratch"/*.tgz; then
  echo "Conflicting archive for $chart:$tag. Use a new chart version." >&2
  exit 1
fi
printf 'chart=%s\ndigest=%s\n' "$chart" "$digest" >> "$GITHUB_OUTPUT"

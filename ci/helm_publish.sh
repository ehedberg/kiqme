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
metadata=$(helm show chart "$archive" | ruby -ryaml -rjson -e 'puts JSON.generate(YAML.safe_load(STDIN.read))')
version=$(jq -er .version <<<"$metadata")
# Helm silently includes a sibling OpenPGP file as a second layer.
[[ ! -e $archive.prov ]] || { echo "Unexpected provenance sidecar" >&2; exit 1; }
[[ ${archive##*/} == "kiqme-$version.tgz" ]]
# Helm maps SemVer build metadata to an underscore in OCI tags.
tag=${version//+/_}

scratch=$(mktemp -d)
trap 'rm -f "$scratch/manifest" "$scratch/config" "$scratch/push.log" "$scratch"/*.tgz; rmdir "$scratch"' EXIT

# Resolve the public tag as a consumer would. A generic 404 (or any other
# lookup failure) is not sufficient evidence that a version is available.
token=$(curl -fsS "https://ghcr.io/token?service=ghcr.io&scope=repository:$repo:pull" |
  jq -er '.token | strings | select(length > 0)')
status=$(curl -sS -o "$scratch/manifest" -w '%{http_code}' \
  -H "Authorization: Bearer $token" -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
  "https://ghcr.io/v2/$repo/manifests/$tag")
if [[ $status == 200 ]]; then
  # A normal Helm pull only returns the chart. Do not endorse extra layers
  # or a config that differs from the tested chart's metadata.
  config=$(jq -er --arg expected "sha256:$expected" '
    select(.schemaVersion == 2 and .subject == null and
      .config.mediaType == "application/vnd.cncf.helm.config.v1+json" and
      (.layers | length) == 1 and
      .layers[0].mediaType == "application/vnd.cncf.helm.chart.content.v1.tar+gzip" and
      .layers[0].digest == $expected)
    | .config.digest' "$scratch/manifest") || {
      echo "Unexpected manifest or conflicting chart at $chart:$tag" >&2
      exit 1
    }
  [[ $config =~ ^sha256:[0-9a-f]{64}$ ]]
  curl -fsSL -H "Authorization: Bearer $token" "https://ghcr.io/v2/$repo/blobs/$config" > "$scratch/config"
  echo "${config#sha256:}  $scratch/config" | sha256sum --check --strict
  jq -es --argjson expected "$metadata" '. == [$expected]' "$scratch/config" >/dev/null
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

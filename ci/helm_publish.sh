#!/usr/bin/env bash
# Publish exactly the archive that passed lifecycle tests. Only expose a
# signing target after fetching that manifest by digest and comparing bytes.
set -euo pipefail
registry=${1:?registry path without the chart name}
archive=${2:?tested chart archive}
expected=${3:?tested SHA-256}
[[ $expected =~ ^[0-9a-f]{64}$ ]]
echo "$expected  $archive" | sha256sum --check --strict

scratch=$(mktemp -d)
trap 'rm -f "$scratch/push.log" "$scratch"/*.tgz; rmdir "$scratch"' EXIT
helm push "$archive" "oci://$registry" 2>&1 | tee "$scratch/push.log"
digest=$(awk '$1 == "Digest:" {print $2}' "$scratch/push.log")
if [[ ! $digest =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "Expected one SHA-256 digest from helm push" >&2
  exit 1
fi
chart="$registry/kiqme"
helm pull "oci://$chart@$digest" --destination "$scratch"
cmp "$archive" "$scratch"/*.tgz
printf 'chart=%s\ndigest=%s\n' "$chart" "$digest" >> "$GITHUB_OUTPUT"

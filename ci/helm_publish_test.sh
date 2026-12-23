#!/usr/bin/env bash
# Exercise the publishing gate without a registry or credentials.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -f "$scratch/archive.tgz" "$scratch/output" "$scratch/log"; rmdir "$scratch"' EXIT
export GITHUB_OUTPUT="$scratch/output" archive="$scratch/archive.tgz"
printf 'tested bytes' > "$archive"
sha=$(sha256sum "$archive" | cut -d' ' -f1)
export digest
digest="sha256:$(printf '%064d' 1)"

helm() {
  case $1 in
    push)
      echo "Digest: $digest" >&2
      [[ $scenario != duplicate ]] || echo "Digest: $digest" >&2
      [[ $scenario != failed ]]
      ;;
    pull)
      [[ $2 == "oci://example.invalid/charts/kiqme@$digest" && $3 == --destination ]]
      cp "$archive" "$4/chart.tgz"
      [[ $scenario != mismatch ]] || echo changed >> "$4/chart.tgz"
      ;;
    *) exit 1 ;;
  esac
}
export -f helm
export scenario
for scenario in failed duplicate mismatch bad_checksum success; do
  expected=$sha
  if [[ $scenario == bad_checksum ]]; then expected=$(printf '%064d' 0); fi
  if bash ci/helm_publish.sh example.invalid/charts "$archive" "$expected" >"$scratch/log" 2>&1; then
    [[ $scenario == success ]]
    grep -Fxq "chart=example.invalid/charts/kiqme" "$GITHUB_OUTPUT"
    grep -Fxq "digest=$digest" "$GITHUB_OUTPUT"
  else
    [[ $scenario != success && ! -s $GITHUB_OUTPUT ]] || { cat "$scratch/log"; exit 1; }
  fi
done

#!/usr/bin/env bash
# Exercise the publishing gate without a registry or credentials.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -f "$scratch"/*; rmdir "$scratch"' EXIT
export GITHUB_OUTPUT="$scratch/output" archive="$scratch/kiqme-1.2.3.tgz"
printf 'tested bytes' > "$archive"
sha=$(sha256sum "$archive" | cut -d' ' -f1)
export existing pushed calls="$scratch/calls"
existing="sha256:$(printf manifest | sha256sum | cut -d' ' -f1)"
pushed="sha256:$(printf '%064d' 1)"

curl() {
  if [[ $2 == https://ghcr.io/token* ]]; then
    echo '{"token":"test"}'
    return
  fi
  [[ ${!#} == https://ghcr.io/v2/example/charts/kiqme/manifests/1.2.3 ]] || exit 1
  # Find the output file without depending on curl option order.
  while [[ $1 != -o ]]; do shift; done
  case $scenario in
    resume|conflict) printf manifest > "$2"; echo 200 ;;
    denied) echo 403 ;;
    unavailable) return 7 ;;
    ambiguous) echo '{"errors":[{"code":"NAME_UNKNOWN"}]}' > "$2"; echo 404 ;;
    *) echo '{"errors":[{"code":"MANIFEST_UNKNOWN"}]}' > "$2"; echo 404 ;;
  esac
}
helm() {
  case $1 in
    show) echo 'version: 1.2.3' ;;
    push)
      echo push >> "$calls"
      echo "Digest: $pushed" >&2
      [[ $scenario != duplicate ]] || echo "Digest: $pushed" >&2
      [[ $scenario != failed ]]
      ;;
    pull)
      [[ $2 == "oci://ghcr.io/example/charts/kiqme@$target" && $3 == --destination ]] || exit 1
      cp "$archive" "$4/chart.tgz"
      if [[ $scenario == mismatch || $scenario == conflict ]]; then echo changed >> "$4/chart.tgz"; fi
      ;;
    *) exit 1 ;;
  esac
}
export -f helm curl
export scenario target
for scenario in failed duplicate mismatch bad_checksum denied unavailable ambiguous conflict resume success; do
  echo "Testing $scenario"
  : > "$calls"
  : > "$GITHUB_OUTPUT"
  target=$pushed
  if [[ $scenario == resume || $scenario == conflict ]]; then target=$existing; fi
  expected=$sha
  if [[ $scenario == bad_checksum ]]; then expected=$(printf '%064d' 0); fi
  if bash ci/helm_publish.sh ghcr.io/example/charts "$archive" "$expected" >"$scratch/log" 2>&1; then
    [[ $scenario == success || $scenario == resume ]]
    grep -Fxq "chart=ghcr.io/example/charts/kiqme" "$GITHUB_OUTPUT"
    grep -Fxq "digest=$target" "$GITHUB_OUTPUT"
  else
    [[ $scenario != success && $scenario != resume && ! -s $GITHUB_OUTPUT ]] || { cat "$scratch/log"; exit 1; }
  fi
  case $scenario in
    failed|duplicate|mismatch|success) [[ $(cat "$calls") == push ]] ;;
    *) [[ ! -s $calls ]] ;;
  esac
done

#!/usr/bin/env bash
# Exercise the publishing gate without a registry or credentials.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -f "$scratch"/*; rmdir "$scratch"' EXIT
export GITHUB_OUTPUT="$scratch/output" archive="$scratch/kiqme-1.2.3.tgz"
printf 'tested bytes' > "$archive"
sha=$(sha256sum "$archive" | cut -d' ' -f1)
export pulls="$scratch/pulls"
export existing pushed calls="$scratch/calls"
export manifest config_body
config_body='{"version":"1.2.3"}'
config_sha=$(printf '%s' "$config_body" | sha256sum | cut -d' ' -f1)
manifest=$(jq -n --arg config "sha256:$config_sha" --arg digest "sha256:$sha" '{
  schemaVersion: 2,
  config: {mediaType:"application/vnd.cncf.helm.config.v1+json", digest:$config},
  layers: [{mediaType:"application/vnd.cncf.helm.chart.content.v1.tar+gzip", digest:$digest}]
}')
existing="sha256:$(printf '%s' "$manifest" | sha256sum | cut -d' ' -f1)"
pushed="sha256:$(printf '%064d' 1)"

curl() {
  if [[ $2 == https://ghcr.io/token* ]]; then
    echo '{"token":"test"}'
    return
  fi
  if [[ ${!#} == https://ghcr.io/v2/example/charts/kiqme/blobs/* ]]; then
    printf '%s' "$config_body"
    return
  fi
  [[ ${!#} == https://ghcr.io/v2/example/charts/kiqme/manifests/1.2.3 ]] || exit 1
  # Find the output file without depending on curl option order.
  while [[ $1 != -o ]]; do shift; done
  case $scenario in
    resume|conflict|config_mismatch) printf '%s' "$manifest" > "$2"; echo 200 ;;
    extra_layer) jq '.layers += [.layers[0]]' <<<"$manifest" > "$2"; echo 200 ;;
    wrong_digest) jq '.layers[0].digest = "wrong"' <<<"$manifest" > "$2"; echo 200 ;;
    denied) echo 403 ;;
    unavailable) return 7 ;;
    ambiguous) echo '{"errors":[{"code":"NAME_UNKNOWN"}]}' > "$2"; echo 404 ;;
    *) echo '{"errors":[{"code":"MANIFEST_UNKNOWN"}]}' > "$2"; echo 404 ;;
  esac
}
helm() {
  case $1 in
    show)
      if [[ $scenario == config_mismatch ]]; then echo 'name: changed'; fi
      echo 'version: 1.2.3'
      ;;
    push)
      echo push >> "$calls"
      echo "Digest: $pushed" >&2
      [[ $scenario != duplicate ]] || echo "Digest: $pushed" >&2
      [[ $scenario != failed ]]
      ;;
    pull)
      echo pull >> "$pulls"
      [[ $2 == "oci://ghcr.io/example/charts/kiqme@$target" && $3 == --destination ]] || exit 1
      cp "$archive" "$4/chart.tgz"
      if [[ $scenario == mismatch || $scenario == conflict ]]; then echo changed >> "$4/chart.tgz"; fi
      ;;
    *) exit 1 ;;
  esac
}
export -f helm curl
export scenario target
for scenario in failed duplicate mismatch bad_checksum denied unavailable ambiguous conflict extra_layer wrong_digest config_mismatch resume success; do
  echo "Testing $scenario"
  : > "$calls"
  : > "$pulls"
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
    mismatch|conflict|resume|success) [[ $(cat "$pulls") == pull ]] ;;
    *) [[ ! -s $pulls ]] ;;
  esac
  case $scenario in
    failed|duplicate|mismatch|success) [[ $(cat "$calls") == push ]] ;;
    *) [[ ! -s $calls ]] ;;
  esac
done

#!/usr/bin/env bash
# Verify the rendered image against the server release's multi-platform index.
set -euo pipefail
archive=${1:?packaged chart}
repo=ehedberg/kiqme
version=$(helm show chart "$archive" | ruby -ryaml -e 'puts YAML.safe_load(STDIN.read).fetch("appVersion")')
image=$(helm template sample "$archive" --set auth.existingSecret=example \
  --show-only templates/statefulset.yaml | ruby -ryaml -e '
    pod = YAML.safe_load(STDIN.read, aliases: true).dig("spec", "template", "spec")
    puts pod.fetch("containers").first.fetch("image")')
index=$(gh release download "$version" --repo "$repo" -p kiqme.index.json -O - | sha256sum | cut -d' ' -f1)
if [[ $image != "ghcr.io/$repo@sha256:$index" ]]; then
  echo "Chart image does not match the $version release index" >&2
  exit 1
fi
gh attestation verify "oci://$image" --repo "$repo" \
  --signer-workflow "$repo/.github/workflows/image.yml" --source-ref "refs/tags/$version"

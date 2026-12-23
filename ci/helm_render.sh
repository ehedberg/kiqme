#!/usr/bin/env bash
set -euo pipefail
chart=charts/kiqme
helm lint "$chart" --strict --set auth.existingSecret=example
render() { helm template sample "$chart" --set auth.existingSecret=example "$@"; }
defaults=$(render)
[[ "$defaults" == "$(render)" ]]
grep -q 'port: 6379' <<<"$defaults"
grep -q 'storage: "8Gi"' <<<"$defaults"
if grep -Eq 'kind: Secret|9121|ServiceMonitor' <<<"$defaults"; then exit 1; fi
grep -Eq 'image: "ghcr.io/ehedberg/kiqme@sha256:[0-9a-f]{64}"' <<<"$defaults"
override="sha256:$(printf '%064d' 1)"
grep -Fq "image: \"mirror/kiqme@$override\"" <<<"$(render --set "image.repository=mirror/kiqme,image.digest=$override")"
grep -Fq 'image: "kiqme:chart-test"' <<<"$(render --set image.repository=kiqme,image.tag=chart-test)"
custom=$(render --set persistence.existingClaim=jobs,metrics.enabled=true,metrics.serviceMonitor.enabled=true)
grep -q 'kind: ServiceMonitor' <<<"$custom"
grep -q 'claimName: "jobs"' <<<"$custom"
if grep -q 'kind: PersistentVolumeClaim' <<<"$custom"; then exit 1; fi
for invalid in image.digest=sha256:bad "image.tag=dev,image.digest=$override" \
    auth.existingSecret=bad..name recoveryMode=bad service.port=0 metrics.serviceMonitor.enabled=true \
    metrics.enabled=true,service.port=9121 auth.existingSecret=; do
  if render --set "$invalid" >/dev/null 2>&1; then
    echo "Unexpected success: $invalid" >&2
    exit 1
  fi
done

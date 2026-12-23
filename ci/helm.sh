#!/usr/bin/env bash
# Run against a disposable kind cluster with the test image already loaded.
set -euo pipefail
chart=${1:?pass the packaged chart}
shift
flags=("$@")
[[ $(kubectl config current-context) == kind-* ]] || exit 1
ns="kiqme-test-$RANDOM"
scratch=$(mktemp -d)
kubectl create namespace "$ns"
export HELM_NAMESPACE=$ns
k() { kubectl -n "$ns" "$@"; }
cleanup() {
  if [[ -n ${forward:-} ]]; then kill "$forward" || true; fi
  rm -f "$scratch/forward" "$scratch/error"
  rmdir "$scratch"
  kubectl delete namespace "$ns" --wait=false
}
trap cleanup EXIT
k wait --for=create serviceaccount/default --timeout=60s
install_chart() {
  helm install queue "$chart" "${flags[@]}" --wait "$@"
}
uninstall_chart() {
  helm uninstall queue --cascade foreground --wait
  # A missing managed Secret can let Helm finish while the old controller exits.
  k wait --for=delete statefulset/queue pod/queue-0 service/queue --timeout=90s
}
password() {
  k get secret queue-auth -o jsonpath='{.data.password}' | base64 -d
}
job() {
  local port=$1 log
  shift
  log="$scratch/forward"
  kubectl -n "$ns" port-forward service/queue ":$port" --address 127.0.0.1 >"$log" 2>&1 &
  forward=$!
  for _ in {1..100}; do
    if grep -q 'Forwarding from' "$log"; then break; fi
    sleep 0.1
  done
  grep -q 'Forwarding from' "$log" || { cat "$log"; exit 1; }
  LOCAL_PORT=$(sed -n "s/.*127[.]0[.]0[.]1:\([0-9]*\) .*/\1/p" "$log" | head -1) ruby ci/helm_job.rb "$@"
  kill "$forward"
  wait "$forward" || true
  unset forward
}
helm template off "$chart" --set-string auth.existingSecret=true,persistence.existingClaim=123 |
  k apply --dry-run=server --validate=strict -f -
install_chart
KIQME_PASSWORD=$(password)
export KIQME_PASSWORD
[[ ${#KIQME_PASSWORD} == 48 ]]
modes=(off enqueue full)
job 6379 enqueue "${modes[0]}"
k delete pod queue-0
k rollout status statefulset/queue --timeout=120s
for mode in "${modes[@]:1}"; do
  helm upgrade queue "$chart" "${flags[@]}" --wait \
    --set "recoveryMode=$mode,service.port=6390,metrics.enabled=true"
  [[ $(password) == "$KIQME_PASSWORD" ]]
  k logs queue-0 > "$scratch/forward"
  full=false
  if [[ $mode == full ]]; then full=true; fi
  grep -q "recovery_admission.*full=$full" "$scratch/forward"
  job 6390 enqueue "$mode"
  k get --raw "/api/v1/namespaces/$ns/services/queue:metrics/proxy/metrics" > /dev/null
done
uninstall_chart
k get pvc queue-data
install_chart
[[ $(password) == "$KIQME_PASSWORD" ]]
job 6379 work "${modes[@]}"
k delete secret queue-auth
if helm upgrade queue "$chart" "${flags[@]}" --dry-run=server \
    --set auth.generateForExistingClaim=true >/dev/null 2>"$scratch/error"; then exit 1; fi
grep -q 'Restore Secret queue-auth' "$scratch/error"
uninstall_chart
if install_chart > /dev/null 2>"$scratch/error"; then exit 1; fi
grep -q 'auth.generateForExistingClaim' "$scratch/error"
install_chart --set auth.generateForExistingClaim=true,persistence.retainOnDelete=false
[[ $(password) != "$KIQME_PASSWORD" ]]
uninstall_chart
remaining=$(k get pvc/queue-data secret/queue-auth --ignore-not-found -o name)
[[ -z $remaining ]]

k create secret generic empty --from-literal=password=
if install_chart --set auth.existingSecret=empty >/dev/null 2>"$scratch/error"; then exit 1; fi
grep -q 'nonempty password' "$scratch/error"
k create secret generic external --from-literal=password=test
k create -f - <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: external
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
YAML
if install_chart --set persistence.existingClaim=external > /dev/null 2>"$scratch/error"; then exit 1; fi
grep -q 'auth.generateForExistingClaim' "$scratch/error"
install_chart --set persistence.existingClaim=external,auth.existingSecret=external,persistence.retainOnDelete=false
uninstall_chart
k get pvc/external secret/external

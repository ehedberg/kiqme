# kiqme on Kubernetes

Run one durable Sidekiq backend. There is no failover. Use a trusted namespace
with a default StorageClass and Helm 4. The pod runs as UID/GID 65532 and
needs a writable volume at /data. Allow 40 seconds for termination.

## Install

Chart 0.1.1 pins the multi-platform image index for `v0.2.0-alpha.1`.
Once published, install it in an existing namespace. For a verified install,
follow the verification steps below instead.

```sh
helm install kiqme oci://ghcr.io/ehedberg/charts/kiqme --version 0.1.1 --wait
```

To test a local checkout, run `helm install kiqme ./charts/kiqme --wait`
from the repository root instead.

Choose a release name starting with a lowercase letter and containing only
lowercase letters, digits and hyphens. Use it as the ClusterIP hostname. The Service
maps port 6379 to 6380. Set `service.port` to change the client port.
Give both Rails and Sidekiq pods these environment variables:

```yaml
env:
  - name: KIQME_PASSWORD
    valueFrom:
      secretKeyRef:
        name: kiqme-auth
        key: password
  - name: REDIS_URL
    value: "redis://:$(KIQME_PASSWORD)@kiqme:6379/0"
```

The generated password is alphanumeric. For arbitrary passwords avoid URL
interpolation and pass the password separately:

```ruby
options = {host: "kiqme", port: 6379, password: ENV.fetch("KIQME_PASSWORD")}
Sidekiq.configure_client { |config| config.redis = options }
Sidekiq.configure_server { |config| config.redis = options }
```

## Verify and install by digest

Starting with 0.1.1, the Helm release workflow signs the OCI manifest using
keyless Cosign and issues GitHub build attestations for both the manifest
and the packaged chart. Wait for the workflow to finish before verifying.
Chart 0.1.0 predates these checks. Helm's `--verify` expects a separate
OpenPGP provenance file and does not verify these signatures.

Use Bash, Helm 4, Cosign 3 and an authenticated GitHub CLI in an empty
directory. Resolve the version once, then verify the digest, workflow identity,
source tag and downloaded bytes before installing. The manifest digest and
archive checksum cover different objects.

```bash
set -euo pipefail
repo=ehedberg/kiqme
version=0.1.1
chart=ghcr.io/ehedberg/charts/kiqme
workflow="$repo/.github/workflows/helm.yml"
ref="refs/tags/helm-v$version"
helm pull "oci://$chart" --version "$version" 2>&1 | tee pull.log
digest=$(awk '$1 == "Digest:" {print $2}' pull.log)
[[ $digest =~ ^sha256:[0-9a-f]{64}$ ]]

cosign verify --certificate-identity "https://github.com/$workflow@$ref" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com "$chart@$digest"
verify=(--repo "$repo" --signer-workflow "$workflow" --source-ref "$ref")
gh attestation verify "oci://$chart@$digest" "${verify[@]}"
gh attestation verify "kiqme-$version.tgz" "${verify[@]}"
helm install kiqme "oci://$chart@$digest" --wait
```

You can also install the verified local archive with `helm install kiqme
./kiqme-0.1.1.tgz --wait`. The chart uses the image index digest recorded
in the `kiqme.io/image-digest` annotation. Set `image.repository` alone to
use a mirror of that index. Set `image.digest` to choose another digest or
`image.tag` to opt into a mutable tag. Image overrides are your responsibility
to verify. See the [server verification guide](https://github.com/ehedberg/kiqme/blob/main/docs/operations.md#verify-a-release).

## Storage and passwords

- Set `persistence.size` (default 8Gi) and optionally `persistence.storageClass`
  at installation. Size for the database, storage overhead and incoming journal.
  Keep both paired files together. Never attach another writer.
- Set `persistence.existingClaim` to use an operator-managed claim. Supply
  `auth.existingSecret` or explicitly authorize new credentials as described below.
  The chart never owns or deletes external claims or Secrets.
- A generated Secret is tied to one claim. Existing claims use their Kubernetes
  UID. New managed claims and their Secrets share a `kiqme.io/storage-id`
  annotation. Preserve these annotations on restore. If the binding is absent
  or mismatched, restore the pair or explicitly set `auth.existingSecret`
  to the credential you intend to use. Do not copy the identifier to new storage.
- For offline rendering and GitOps, set `auth.existingSecret` to a Secret
  with a **nonempty** UTF-8 `password` key. Empty passwords disable authentication.
  Offline renders cannot inspect the key. Validate it before deployment.
  Restart clients and server after rotation.
  Configure GitOps pruning separately. Helm retention annotations apply to Helm.
- Live installs and upgrades check the default ServiceAccount, selected
  Secret and claim and require read access to them in the namespace.
  Protect Helm release records as credentials.
  A fresh install generates a password. Upgrades reuse it.
- Run `helm uninstall kiqme --cascade foreground --wait=legacy` and wait for the
  StatefulSet and pod to disappear. Reinstall with the same name, namespace
  and values. The generated Secret and claim survive by default.
  Retained storage can incur charges. For disposable
  chart-managed storage set `persistence.retainOnDelete=false` **before**
  uninstall. This deletes the claim and generated Secret. Actual volume deletion
  depends on the storage provider's reclaim policy.
- If the Secret is missing, restore it or supply an existing Secret. To issue
  a new password for existing storage, reinstall with `auth.generateForExistingClaim=true`
  for that live install only. Upgrades stop if the generated Secret is missing
  because a running pod would keep its old password. Remove the override
  on the next upgrade and update clients. Avoid switching storage or Secret
  ownership in place.

## Recovery and monitoring

`recoveryMode` defaults to `"off"`. Connections wait for replay. With dedicated
Sidekiq keys, `enqueue` admits producer writes early and `full` also supports
worker startup and heartbeats. Delivery still waits for replay. Other commands
can return LOADING. TCP readiness tracks admission, not replay completion.
Allow enough Helm wait time for large stores. No liveness timer interrupts replay.

Set `metrics.enabled=true` for unauthenticated Prometheus metrics on port
9121 at /metrics. Restrict network access. With the ServiceMonitor CRD installed,
also set `metrics.serviceMonitor.enabled=true` and supply selector labels via
`metrics.serviceMonitor.labels`. Both options default to false.

CPU and memory requests default to 100m and 128Mi. The memory limit is 256Mi.
Override `resources` for your workload. See values.yaml for all settings.

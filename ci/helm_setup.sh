#!/usr/bin/env bash
set -euo pipefail
cd "$RUNNER_TEMP"
curl -fsSLO https://get.helm.sh/helm-v4.3.3-linux-amd64.tar.gz
echo '6cdf79e68da335e67f615c89c9ff090ff4733dbfef5ee8fd5f93ffbdd7460656  helm-v4.3.3-linux-amd64.tar.gz' | sha256sum -c -
tar xzf helm-v4.3.3-linux-amd64.tar.gz linux-amd64/helm
echo "$RUNNER_TEMP/linux-amd64" >> "$GITHUB_PATH"

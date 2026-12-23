#!/usr/bin/env bash
# Run from the project root after cargo build. Keep upstream code and gem
# installation away from the runner's credentials and Actions cache.
set -euo pipefail

mkdir -p target/ci-logs
docker run --rm --security-opt=no-new-privileges \
  -e KIQME_CI_STORAGE \
  -e BUNDLE_WITHOUT=load_test:tui \
  -v "$PWD/target/debug/kiqme:/work/kiqme/target/debug/kiqme:ro" \
  -v "$PWD/target/debug/examples/recovery_fixture:/work/kiqme/target/debug/examples/recovery_fixture:ro" \
  -v "$PWD/ci:/work/kiqme/ci:ro" \
  -v "$PWD/examples:/work/kiqme/examples:ro" \
  -v "$PWD/scripts:/work/kiqme/scripts:ro" \
  -v "$PWD/target/ci-logs:/work/kiqme/target/ci-logs" \
  -w /work/kiqme \
  ruby:4.0.7-trixie@sha256:cb7e8ade83823d88a8ed9d56da1df9fffe76bc1f5d2edaada3c79f84db92fcbc \
  bash -euc '
    git init -q ../sidekiq
    git -C ../sidekiq fetch --depth=1 https://github.com/sidekiq/sidekiq.git "$1"
    git -C ../sidekiq checkout --detach FETCH_HEAD
    cd ../sidekiq
    bundle install
    cd ../kiqme
    exec bash ci/sidekiq.sh
  ' bash "${1:?Sidekiq ref required}"

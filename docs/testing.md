# Testing kiqme

## Running and testing

With kiqme running and Sidekiq's Ruby dependencies installed, run
`ruby -I../sidekiq/lib examples/sidekiq_smoke.rb` to enqueue and fetch an
immediate job, schedule/promote/fetch jobs, and verify NOSCRIPT reload using
Sidekiq's real enqueuer. A future job must stay scheduled. Run against a
**disposable server**: the smoke test uses the global schedule set and
flushes the script cache. It cleans up its own jobs and unique queue.
Set `REDIS_URL` to override `redis://127.0.0.1:6380/0`.
The script checks the supported Lua source and its SHA1 against Sidekiq,
then exercises transactional pagination, scheduled-job removal, dead-job
trimming and queue cleanup. It also publishes real launcher heartbeats,
looks up a process, decodes its worker-state hash, enumerates ProcessSet and
WorkSet, finds active work, prunes a stale process and checks idle cleanup.
It resets Sidekiq's process-cleanup throttle for repeatable cleanup checks,
and exercises key/hash enumeration, scheduled-job search/JID lookup and
rescheduling later and then due before promotion and fetching.
It also persists and reads histogram buckets, checks accumulation/expiry,
and flushes/queries execution metrics for successful and failed jobs.
That smoke does not start worker/poller threads. For a separate real CLI boot
and job-execution check, run
`ruby -I../sidekiq/lib examples/sidekiq_worker_smoke.rb` against a disposable
kiqme server. It boots the sibling Sidekiq CLI, enqueues a job on a unique
queue, verifies its Redis result/JID, requests graceful shutdown and checks
acknowledgement, processed stats and process-registration cleanup. It removes
its own job/queue/process keys; global processed statistics remain. Failed
runs retain a temporary diagnostic worker log. REDIS_URL also applies here.

The full Sidekiq suite passed against a disposable kiqme server: **782 runs,
5656 assertions, 0 failures, 0 errors, 2 skips**. The real CLI worker smoke
also passed. This is compatibility evidence for the exercised paths; full
Redis compatibility is not implied. Durability requires `--data`; it does
not add reliable worker recovery after a job has been popped.

The Tokio listener uses one task per connection. Defaults are 64 MiB
per request and 65536 arguments. CLI connection admission defaults to 128; use
`--max-connections` to change it. Override request limits with `--max-frame`
(bytes) and `--max-args`, and storage caching with `--cache-bytes`. The capacity
test image uses a 1 MiB frame limit and eight connections. Run the separate loopback tests with
`cargo test --lib monitoring::tests -- --ignored` and
`cargo test --test resp -- --ignored` and
`cargo test --test persistence -- --ignored` and
`cargo test --test resource_limits -- --ignored`.

```sh
cargo run -- --version
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

## Continuous integration

[GitHub Actions](../.github/workflows/ci.yml) runs on PRs, pushes to main, manual
requests and daily at 06:17 UTC. The Rust job uses Rust 1.100.1 and runs fmt,
Clippy, all tests (including SIGKILL recovery) and the separate TCP/recovery checks. Integration jobs use Ruby 4.0.7
and test both storage modes against the known Sidekiq revision
`9256a7d9b021845fd2c0d8541e350747a245c81c` and upstream `main`.
The rolling job catches upstream changes even without a kiqme commit.
A separate capacity job enqueues 256 MiB, SIGKILLs, restarts and verifies a drain
under a 128 MiB no-swap limit. Manual workflow dispatch with
`full_capacity=true` runs the 64 MiB / 1 GiB / 10 GiB ladder. See the
[capacity report and reproduction commands](memory-capacity.md).

Each integration job checks out kiqme and Sidekiq as siblings, installs the
Sidekiq bundle, builds kiqme, then runs [ci/sidekiq.sh](../ci/sidekiq.sh). Persistent jobs create a fresh redb
file under `target/ci-logs/tmp/`; memory jobs omit `--data`. It
first checks Sidekiq's scheduler source against the two explicit Lua fixtures;
an unknown source fails with its SHA1 and requires review. It then starts a
fresh kiqme process, runs both Ruby smokes and `bundle exec rake test` from
Sidekiq, and stops kiqme on success or failure. An occupied test port is an
error. No Redis service or existing development server is used.

To reproduce locally with Sidekiq's gems installed:

```sh
cargo build --locked
# Use an unused port; the script overrides REDIS_URL for its disposable server.
KIQME_CI_PORT=16380 bash ci/sidekiq.sh
KIQME_CI_PORT=16380 KIQME_CI_STORAGE=persistent bash ci/sidekiq.sh
```

The script uses the Ruby/Bundler on PATH and the sibling Sidekiq Gemfile.
For rbenv, select the appropriate Ruby in your shell first. Console output
contains concise test summaries; complete logs are in `target/ci-logs/`.
Failed hosted runs upload that directory as a seven-day diagnostic artifact,
including worker logs retained on failure. Upstream does not commit its
Gemfile.lock; hosted jobs resolve and cache gems from its Gemfile.
Action references are pinned to release commits with version comments.

To count commands in a local Sidekiq test run captured with Redis MONITOR:

```sh
cargo run --example commands < sidekiq-commands.log
```

The capture is ignored by Git and isn't needed to build or test.

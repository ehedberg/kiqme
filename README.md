# kiqme

[Project handoff and architecture](docs/handoff.md)

Licensed under the [Apache License 2.0](LICENSE).

Rust 2024 server for exploring Sidekiq Redis compatibility. Run `cargo run`
to listen on 127.0.0.1:6380. The server accepts pipelined RESP2/3 commands.
Without `--data`, data lives in memory and is lost on restart. Use
`cargo run -- --data ./kiqme.redb` for redb-backed persistence. Commits are
durable before successful replies. Buffered pipelines and concurrent clients
share bounded group commits; EXEC and scheduler operations remain atomic, and BRPOP
preserves connection ordering. Expiration deadlines survive restarts and include downtime.
On this prototype branch, persistent lists live directly in redb; memory mode
retains `VecDeque`. Schema 2 rejects schema-1 files without migration. Use a fresh
file when comparing branches. List pushes/pops change individual records; only
list metadata stays in the in-memory keyspace. Deep list pagination walks records.
See [the prototype and matched benchmarks](docs/direct-lists-benchmark.md) and
[the comparison with actual Redis](docs/redis-lists-benchmark.md).
The persistent page cache defaults to 16 MiB; override with `--cache-bytes`
(for example, `--cache-bytes 16777216`). Startup additionally uses up to 2 MiB of
temporary read windows, discarded after open, to accelerate full integrity
verification. See [startup measurements and cache tuning](docs/startup-benchmark.md).
[The 128 MiB container capacity test](docs/memory-capacity.md) verifies acknowledged
list data through SIGKILL, recovery and a checked drain using a bounded profile.
See [storage design, format and limits](docs/storage.md). Authentication is opt-in; see below.

## Configuration

Each setting uses the first available value in this order.
**Command line > environment > TOML file > built-in default.**
Select a file with `--config PATH` or `KIQME_CONFIG`. The flag wins if both
are set. Without either, kiqme skips file loading. Relative paths resolve
from the process working directory. Unreadable files, unknown keys and
incorrect TOML types prevent startup.

Copy [kiqme.toml.example](kiqme.toml.example) for a complete list of settings
and defaults, or save this shorter example as `kiqme.toml`.

```toml
bind = "127.0.0.1:6380"
data = "./kiqme.redb"
max_connections = 64
log_format = "json"
shutdown_timeout = 20
```

`KIQME_MAX_CONNECTIONS=96 cargo run -- --config kiqme.toml --max-connections 128`
uses 128 connections and keeps the other file settings.

Validate the effective settings or inspect them as TOML without starting the server.

```sh
kiqme --config kiqme.toml --check-config
kiqme --config kiqme.toml --print-config
```

Both commands apply overrides and return a nonzero exit status on invalid
settings. They skip DNS lookups, port binding and storage access. Use
`--check-config` for a short success message. With `--print-config` (alone
or with both flags), stdout contains only TOML. Unset options are omitted
and a nonempty password appears as `"[REDACTED]"`. Restore the password
before using that output as a configuration file.

Run `kiqme --help` for all flags and environment names. Every server flag
has a top-level TOML key with underscores in place of hyphens. For example,
`--slow-operation-ms` maps to `slow_operation_ms` and `KIQME_SLOW_OPERATION_MS`.
Use integers for counts, byte sizes and durations, and quoted strings for
everything else. Environment names always use the uppercase TOML key prefixed with
`KIQME_`.

| Flag | Environment | TOML |
| --- | --- | --- |
| `--requirepass` | `KIQME_REQUIREPASS` | `requirepass` |
| `--log-filter` | `KIQME_LOG_FILTER` | `log_filter` |

When upgrading, rename `KIQME_PASSWORD` to `KIQME_REQUIREPASS` and `RUST_LOG`
to `KIQME_LOG_FILTER` before restarting. The old names are ignored. If the old
password variable was your only authentication setting, the server will start
without authentication until you rename it.

Protect files containing passwords and keep them out of version control.
An empty password disables authentication for the default user.

## On-demand backups

On Unix, start a persistent server with a nonempty snapshot path. After the server
reports ready, send SIGUSR1 to that process only. **Without this option SIGUSR1
can terminate the server.**

```sh
./target/release/kiqme --data live.redb --snapshot-dir ./backups &
pid=$!
# Once ready, request a snapshot
kill -USR1 "$pid"
```

Each completed backup appears as a new `backups/kiqme-<unix-nanoseconds>.redb`
file. The server logs `snapshot_complete` after syncing the directory or
`snapshot_failed` if publication fails. A `snapshot_published_unsynced` warning
means the file is visible but its directory entry may be lost on power failure.
Requests received during database recovery wait for it to finish. Requests run
one at a time and repeated signals may coalesce. Allow space for a full
copy and extra live database growth while writes continue. Protect the files
like production data and manage retention yourself.

To restore, stop workers and the old server, copy a completed snapshot to a
fresh path, then start the same kiqme version with `--data` pointing to that
copy. All logical databases reflect one committed point when the background
read starts. Expiration clocks keep running. Jobs popped before that point
are absent, jobs processed since then may replay, and later enqueues are lost.
Review scheduled jobs and retries before restarting workers.

## Regular throughput benchmarks

Use [redis-performance/sidekiq-benchmark](https://github.com/redis-performance/sidekiq-benchmark)
for Sidekiq queue throughput and latency at multiple worker counts. Start a
**disposable** release server in one terminal (omit `--data` for memory mode):

```sh
cargo build --release --locked
./target/release/kiqme --bind 127.0.0.1:6380 \
  --data /tmp/kiqme-benchmark-unique.redb --max-connections 512
```

Use a fresh database path for each independent run. In another terminal:

```sh
docker run --rm --network host redis/sidekiq-benchmark \
  --url redis://127.0.0.1:6380/0 --tag kiqme-persistent
# Short compatibility/performance smoke:
docker run --rm --network host redis/sidekiq-benchmark \
  --url redis://127.0.0.1:6380/0 --tag kiqme-persistent \
  --workers 10,50,100,200 --jobs 50000
```

Host networking here assumes Linux. Raise connection admission for the 200-worker
trial; the regular default is 128. These commands use the regular performance
profile, **not** the eight-connection 128 MiB capacity-test profile. Record the
benchmark image ID/digest, server revision, worker counts, payload size, machine
and resource limits; pin the image for matched comparisons. Use explicit tags
because automatic labels come from the Redis-compatible INFO version.

The benchmark pre-fills queues and drains them with BRPOP. Its jobs/s measures
the worker drain phase; prefill time is excluded. Its job latency
includes queue waiting; it is not per-command push/pop latency. Its Rust workers
exercise queue mechanics and omit some Ruby Sidekiq metrics housekeeping. Keep
the Ruby compatibility suite and separate SIGKILL/capacity verification. Compare
Redis memory-only and persistence modes separately, with durability settings
stated alongside results. A [50,000-job smoke in both storage modes](docs/sidekiq-benchmark-smoke.json)
completed all four worker counts without errors; it is not an isolated baseline.
The [matched Redis comparison](docs/sidekiq-redis-benchmark.md) repeats this workload
with the same 128 MiB/no-swap/two-CPU limits across both servers and persistence policies.

## Supported command subset

- Connection and database commands: AUTH (password or username/password), HELLO 2/3 (AUTH and SETNAME options), CLIENT SETINFO, PING, ECHO,
  SELECT (0–15), FLUSHDB, INFO (supported sections: Server, Clients, Memory,
  Persistence, Stats, Replication, Keyspace; DEFAULT/ALL/EVERYTHING select
  these sections, and unknown sections return no fields).
- Transactions: MULTI, EXEC, DISCARD. Commands queue per connection; EXEC
  runs them atomically and returns an array of replies. Unknown commands or
  invalid command arity abort EXEC; runtime errors appear in the reply array
  and do not roll back writes. BRPOP inside EXEC never waits. WATCH/UNWATCH
  are unsupported.
- Keys: TYPE, EXISTS, DEL, UNLINK (synchronous), EXPIRE and PEXPIRE
  (NX or XX; options validate even for missing keys), TTL, PTTL, PERSIST,
  SCAN (MATCH, COUNT, TYPE).
- Strings: SET (NX or XX, EX or PX), GET, MSET, MGET, INCR, INCRBY.
- Bitfields: BITFIELD GET/SET/INCRBY, BITFIELD_RO GET, signed i1–i64 and
  unsigned u1–u63 fields, absolute bit offsets or width-scaled `#` offsets,
  and OVERFLOW WRAP/SAT/FAIL. Operations execute in order on ordinary binary
  strings using most-significant-bit order. Reads past the end return zero;
  writes zero-fill gaps and preserve expiry. FAIL yields a null result while
  later operations continue. Starting offsets are limited to 512 MiB.
  BITFIELD_RO accepts overflow directives but rejects SET/INCRBY.
- Lists: LPUSH, RPUSH, LPOP and RPOP (single element), LLEN, LINDEX,
  LRANGE, LREM, BRPOP (multiple queues, fractional seconds, 0 waits indefinitely).
- Sets: SADD, SREM, SCARD, SISMEMBER, SMEMBERS, SSCAN (cursor, MATCH,
  COUNT). Scan replies contain a bulk-string cursor and an array of members
  in both RESP2/3. COUNT is a work hint before filtering; empty pages can
  have a nonzero cursor. MATCH supports binary Redis globs (`*`, `?`,
  bracket classes/ranges, `^` negation and backslash escapes).
- Hashes: HSET (multiple field/value pairs), HMSET, HSETNX, HGET, HMGET,
  HGETALL, HDEL, HLEN, HEXISTS, HKEYS, HVALS, HINCRBY (signed 64-bit),
  HSCAN (MATCH, COUNT).
  Fields and values are binary safe. HGETALL returns a flat RESP2 array or
  RESP3 map; HMGET preserves requested order and nulls for absent fields.
  Updates preserve key expiry; removing the last field removes the key.
- Sorted sets: ZADD (multiple pairs, NX or XX, CH), ZINCRBY, ZCARD, ZREM,
  ZPOPMIN (optional count), ZRANGE (ranks or BYSCORE, REV, LIMIT with
  BYSCORE, WITHSCORES), ZREMRANGEBYRANK, ZREMRANGEBYSCORE,
  ZSCAN (MATCH, COUNT).
  ZINCRBY creates missing members, adds fractional/negative increments,
  preserves key expiry and rejects NaN results without changing the member.
  Score input accepts decimal numbers and infinity spellings; hexadecimal
  floats are unsupported. Score bounds accept infinities and exclusive `(`
  bounds. Equal scores
  sort by member bytes. RESP3 scored replies contain member/score pairs.
- Scripting: SCRIPT LOAD/EXISTS/FLUSH (SYNC or ASYNC), EVALSHA for the
  two exact Sidekiq scheduler scripts: the [current ZRANGE BYSCORE version](scripts/sidekiq_zpopbyscore.lua)
  and the [original ZRANGEBYSCORE version](scripts/sidekiq_zpopbyscore_legacy.lua),
  each with one key and one score argument. Due-member selection and removal are atomic.
  The script cache is shared across connections and databases; FLUSHDB
  preserves it. Each version has its own loaded SHA; loading either does
  not load the other, and SCRIPT FLUSH clears both. Unknown hashes return
  NOSCRIPT so Sidekiq can reload.
  Unsupported script sources are rejected; there is no general Lua runtime
  or EVAL support. ASYNC flush currently completes synchronously.

INFO identifies `server_name:kiqme` and the actual `kiqme_version`.
`redis_version:7.0.0` is explicitly labeled as a Sidekiq minimum-version
compatibility marker. It does not claim full Redis 7 compatibility. Uptime,
connection counts and live keyspace counts are measured. `used_memory` and
`used_memory_peak` measure live process-wide global-allocator blocks and their
allocation-event high-water mark. `used_memory_rss` reports OS resident memory;
logical dataset bytes use `kiqme_dataset_logical_bytes` and
`kiqme_dataset_logical_peak_bytes`. See the measurement boundaries below.
There is no eviction. INFO reports whether redb persistence is enabled and
whether durability is immediate or absent. Only INFO Keyspace enumerates entries;
INFO Memory reads maintained counters and OS statistics.

Sorted-set ranges and pops currently sort all members in memory (O(n log n)).
ZADD INCR/GT/LT and BYLEX are unsupported. HSCAN NOVALUES and
ZSCAN NOSCORES are unsupported. HSCAN/ZSCAN return flat bulk-string pairs
in both RESP2 and RESP3; ZSCAN MATCH filters members, not their scores.
SCAN TYPE filters key types case-insensitively; unknown types match no keys.
SCAN/HSCAN/ZSCAN currently rebuild a stable hash order per page (O(n log n)
time and O(n) temporary metadata). SSCAN uses its persistent bucket index.
All scans use stable hash order and keep no per-client cursor state.
Pages and cursor values differ from Redis's internal table layout. Members
present throughout a full scan are visited despite other additions/removals;
scans are not snapshots. Set membership changes now cost O(log n).

In persistent mode, only list metadata must stay in RAM; other value types still
load their full contents. redb's cache, command buffers and replies also use RAM.
List indexing/ranges walk from the nearer endpoint; middle pages cost linear
work in their distance from that endpoint.

Each database has its own lock. In memory mode, a shared execution gate allows
ordinary commands to run concurrently and gives EXEC exclusive access across
all databases, script-cache commands and expiry sweeps. Persistent mode
serializes requests through that gate until the durable commit completes. No locks cross async waits.
Transaction queues are limited to `--max-frame` aggregate request bytes and
`--max-args` commands; exceeding either limit aborts the transaction.
Expired keys are removed on access and
by a one-second sweep. Blocked consumers check queues in argument order.
Competing consumers have no guaranteed wake order.

## Monitoring and logging

```sh
cargo run -- --metrics-bind 127.0.0.1:9121 --log-format json --slow-operation-ms 100
curl http://127.0.0.1:9121/metrics
```

Prometheus HTTP exposition is opt-in through `--metrics-bind`. The listener
has no authentication; choose an address reachable by your monitoring system.
`GET /metrics` serves Prometheus text format. INFO remains available over RESP2/3.
There is no OTLP export.

Both interfaces use the same instrumentation for uptime, connections, blocked
clients, network bytes, request counts, error replies, durable commits and slow
operations. Prometheus additionally exposes execution and store-phase histograms.
Command labels use a fixed vocabulary; unknown names become `UNKNOWN`. Keys,
arguments, queue names and job payloads are excluded from labels and diagnostics.

Requests are counted once when handled, including MULTI queueing; EXEC children
are not counted again. A canceled BRPOP is counted once and has its own cancellation
counter. `kiqme_request_errors_total` counts top-level RESP errors;
`kiqme_error_replies_total` and INFO's `total_error_replies` also include EXEC
child errors and protocol errors. These are execution observations, not counts of
replies successfully delivered or writes acknowledged as durable. A failed commit
increments `kiqme_storage_errors_total` and sets `kiqme_store_available` to zero.

Memory measurements have separate meanings and lifetimes:

| INFO field | Prometheus metric | Meaning |
| --- | --- | --- |
| `used_memory`, `allocator_allocated` | `kiqme_allocator_allocated_bytes` | Live bytes in process-wide Rust global-allocator blocks |
| `used_memory_peak` | `kiqme_allocator_allocated_peak_bytes` | Allocator high-water mark since process start |
| `used_memory_rss` | `kiqme_process_resident_memory_bytes` | Current OS-reported process RSS |
| `kiqme_used_memory_rss_peak` | `kiqme_process_resident_memory_peak_bytes` | RSS high-water mark maintained by the OS |
| `kiqme_dataset_logical_bytes` | `kiqme_dataset_logical_bytes` | Stored key/value bytes, including persistent list payload on disk |
| `kiqme_dataset_logical_peak_bytes` | `kiqme_dataset_logical_peak_bytes` | Largest logical dataset at a command boundary since store initialization |

The executable retains the System allocator and wraps allocation, zeroed allocation,
reallocation and deallocation with atomic accounting. Linux (glibc/musl) and Apple
platforms use native usable-block sizes, including size-class rounding. Other targets
count requested allocation sizes; `kiqme_memory_measurement` and the Prometheus
`kiqme_allocator_info` label identify the source. Allocator bytes include Rust
collections, connection buffers, transactions, telemetry and redb cache allocations.
They exclude retained free arena pages, allocator metadata outside the live blocks,
stacks, mapped files and allocations that bypass Rust's global allocator. **RSS is
separate** and can remain high after jobs drain and their allocations are freed.

Linux reads the kernel's VmRSS/VmHWM counters from `/proc/self/status`; Apple platforms
use Mach task resident size and maximum resident size. RSS has the OS's accounting
precision, rather than being an allocator estimate. If unavailable, RSS fields are
omitted and `kiqme_rss_available` / `kiqme_process_rss_available` are zero.

Allocator peaks update on allocation events; RSS peaks come from the OS. Logical
bytes and their peak update on command mutations, including EXEC children, using
cached collection byte counts. These peaks require neither monitoring reads nor
`--metrics-bind`. Allocator/RSS peaks have process lifetime; logical peaks have
store lifetime and are initialized from recovered data, not persisted history.
Realloc backend-internal temporary storage is outside the global-allocator counters.

Logical bytes exclude all container/allocator overhead. They include expired values
until access or the expiry sweep reclaims them, and peak tracking includes states
later rolled back after storage failure. Current logical bytes are restored on
rollback. A drained queue can correctly leave 13 logical bytes (`queues` plus
`default`), while allocator/RSS usage and the retained peaks remain much larger.

Only live keyspace counts (`kiqme_keys`, `kiqme_expiring_keys`) are sampled, at startup
and every 15 seconds when metrics are enabled, and on INFO Keyspace. Sampling holds
store/database locks and can delay commands with many keys; it does not traverse
collection contents or perform writes. `kiqme_keyspace_sample_timestamp_seconds`
exposes freshness (zero means no sample has completed). HTTP scrapes take no database
locks. Live keyspace counts across databases are not snapshots of concurrent memory
writes. Failed stores stop background keyspace sampling.

`kiqme_request_execution_seconds` measures execution and reply encoding, excluding
execution-gate waits, durable commits, writer admission and socket I/O. EXEC includes
its children's execution; BRPOP sums completed queue checks and excludes encoding.
Intentional producer waits have a separate `kiqme_blocking_wait_seconds` histogram
and do not trigger slow-operation logs. `kiqme_operation_seconds{phase="gate"}`
measures execution-gate acquisition, `phase="writer_queue"` measures persistent
admission/scheduling, and `phase="commit"` measures redb's durable finish. These
measurements are not an end-to-end client latency histogram; execution in a group
can precede its shared commit, and phases can overlap across requests.

Logs go to stderr. `--log-format text` is the default; `json` emits one structured
JSON event per line. `KIQME_LOG_FILTER` controls levels (default `info`). Startup events
include version, storage mode, bind address, limits and startup/recovery duration.
Storage failures are errors; routine disconnect/protocol diagnostics are debug
level. Repeated expiry failures are logged once until recovery.

`--slow-operation-ms` defaults to 100; zero disables slow detection. Requests,
gate waits, writer queue waits and commits crossing the threshold increment
`kiqme_slow_operations_total`. At most one slow event is logged per second per
store, with suppressed events counted in `kiqme_slow_logs_suppressed_total`.
Logs identify the phase, fixed command name (when applicable), elapsed time and
error outcome. Command diagnostics contain no request arguments.

The executable uses a bounded, nonblocking log writer (1,024 queued lines), so a
slow stderr consumer cannot stall writes. Full queues drop logs; the cumulative
`kiqme_log_lines_dropped` gauge is refreshed by the one-second maintenance loop.
Abrupt termination can lose buffered logs.

## Graceful shutdown

Send SIGTERM or SIGINT on Unix, or press Ctrl-C. The server stops accepting
connections and snapshot requests, closes idle connections and wakes clients
waiting on empty BRPOP queues. It finishes submitted pops, complete commands
already buffered for execution, active commits, replies and any running snapshot.
After a successful BRPOP, the server processes buffered commands in order.
If shutdown cancels a waiting BRPOP, the connection closes and later commands
in that pipeline are discarded. A MULTI without EXEC is also discarded.
Stop producers and workers first if you need
to avoid disconnects during deployment.

On Unix a dedicated signal thread starts the deadline even when all runtime
workers are busy. The default deadline is 30 seconds. Set `--shutdown-timeout SECONDS` to a
positive integer and allow longer than this in the service manager. The server
logs `shutdown_started`, closes storage after draining, logs `shutdown_complete`
and flushes buffered logs on normal exit. If the deadline expires, the process
exits with status 1. A committed write may have no reply, logs may be lost and
a partial snapshot may remain under a temporary name. Memory-only data is
discarded on exit. Shutdown does not create a snapshot.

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

[GitHub Actions](.github/workflows/ci.yml) runs on PRs, pushes to main, manual
requests and daily at 06:17 UTC. The Rust job uses Rust 1.100.1 and runs fmt,
Clippy, all tests (including SIGKILL recovery) and the separate TCP/recovery checks. Integration jobs use Ruby 4.0.7
and test both storage modes against the known Sidekiq revision
`9256a7d9b021845fd2c0d8541e350747a245c81c` and upstream `main`.
The rolling job catches upstream changes even without a kiqme commit.
A separate capacity job enqueues 256 MiB, SIGKILLs, restarts and verifies a drain
under a 128 MiB no-swap limit. Manual workflow dispatch with
`full_capacity=true` runs the 64 MiB / 1 GiB / 10 GiB ladder. See the
[capacity report and reproduction commands](docs/memory-capacity.md).

Each integration job checks out kiqme and Sidekiq as siblings, installs the
Sidekiq bundle, builds kiqme, then runs [ci/sidekiq.sh](ci/sidekiq.sh). Persistent jobs create a fresh redb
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

## Authentication

Authentication is opt-in. Set `KIQME_REQUIREPASS` in the server environment or pass
`--requirepass PASSWORD` (overrides the environment). Invalid UTF-8 passwords
are rejected at startup without logging the value. An empty password disables
authentication, as with Redis requirepass. By default the username is `default`;
`--username worker` selects a single named user instead and requires a nonempty
password. That user has full access to all supported commands and databases.
Multiple users, ACL rules, ACL commands and runtime credential rotation are not
implemented. Restart the server to change credentials; credentials are not stored
in the data file.

Clients can use `AUTH password` for the default user, `AUTH username password`,
or `HELLO 3 AUTH username password`. Unauthenticated commands return NOAUTH;
invalid credentials return WRONGPASS. HELLO SETNAME validates and acknowledges
the name without retaining it. Authentication is per connection, including for
blocking commands and transactions. Failed authentication preserves an existing
login and failed HELLO leaves the protocol unchanged.

For Sidekiq, set `REDIS_URL=redis://default:secret@127.0.0.1:6380/0` in the client
environment (use the configured username for a named user). Prefer the server
environment variable over a command-line password to avoid process-list exposure.
Passwords are sent in plaintext over TCP; kiqme does not implement TLS. Use a
trusted network or a TLS proxy. The separate Prometheus listener remains
unauthenticated.

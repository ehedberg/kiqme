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
See [storage design, format and limits](docs/storage.md). There is no authentication.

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

- Connection and database commands: HELLO 2/3, CLIENT SETINFO, PING, ECHO,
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
connection counts and live keyspace counts are measured. Memory fields count
logical dataset bytes (keys, values, hash fields and 8-byte scores), excluding
allocator/container overhead, scripts, connection buffers and transaction
queues. The memory peak is sampled on INFO calls, not every write. Persistent list bytes
are logical dataset bytes on disk, not a measurement of resident payload memory.
There is no eviction. INFO reports whether redb persistence is enabled and
whether durability is immediate or absent. INFO
currently visits all stored entries even when selecting a narrow section.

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

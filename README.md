# kiqme

[Project handoff and architecture](docs/handoff.md)

Rust 2024 server for exploring Sidekiq Redis compatibility. Run `cargo run`
to listen on 127.0.0.1:6380. The server accepts pipelined RESP2/3 commands.
Data lives in memory and is lost on restart. There is no authentication.

## Supported command subset

- Connection and database commands: HELLO 2/3, CLIENT SETINFO, PING, ECHO,
  SELECT (0–15), FLUSHDB.
- Transactions: MULTI, EXEC, DISCARD. Commands queue per connection; EXEC
  runs them atomically and returns an array of replies. Unknown commands or
  invalid command arity abort EXEC; runtime errors appear in the reply array
  and do not roll back writes. BRPOP inside EXEC never waits. WATCH/UNWATCH
  are unsupported.
- Keys: TYPE, EXISTS, DEL, UNLINK (synchronous), EXPIRE and PEXPIRE
  (NX or XX), TTL, PTTL, PERSIST.
- Strings: SET (NX or XX, EX or PX), GET, MSET, MGET, INCR, INCRBY.
- Lists: LPUSH, RPUSH, LPOP and RPOP (single element), LLEN, LINDEX,
  LRANGE, LREM, BRPOP (multiple queues, fractional seconds, 0 waits indefinitely).
- Sets: SADD, SREM, SCARD, SISMEMBER, SMEMBERS, SSCAN (cursor, MATCH,
  COUNT). Scan replies contain a bulk-string cursor and an array of members
  in both RESP2/3. COUNT is a work hint before filtering; empty pages can
  have a nonzero cursor. MATCH supports binary Redis globs (`*`, `?`,
  bracket classes/ranges, `^` negation and backslash escapes).
- Hashes: HSET (multiple field/value pairs), HMSET, HSETNX, HGET, HMGET,
  HGETALL, HDEL, HLEN, HEXISTS, HKEYS, HVALS and HINCRBY (signed 64-bit).
  Fields and values are binary safe. HGETALL returns a flat RESP2 array or
  RESP3 map; HMGET preserves requested order and nulls for absent fields.
  Updates preserve key expiry; removing the last field removes the key.
- Sorted sets: ZADD (multiple pairs, NX or XX, CH), ZCARD, ZREM,
  ZPOPMIN (optional count), ZRANGE (ranks or BYSCORE, REV, LIMIT with
  BYSCORE, WITHSCORES), ZREMRANGEBYRANK, ZREMRANGEBYSCORE.
  Score bounds accept infinities and exclusive `(` bounds. Equal scores
  sort by member bytes. RESP3 scored replies contain member/score pairs.
- Scripting: SCRIPT LOAD/EXISTS/FLUSH (SYNC or ASYNC), EVALSHA for the
  exact [Sidekiq scheduler script](scripts/sidekiq_zpopbyscore.lua), with
  one key and one score argument. Due-member selection and removal are atomic.
  The script cache is shared across connections and databases; FLUSHDB
  preserves it. Unknown hashes return NOSCRIPT so Sidekiq can reload.
  Unsupported script sources are rejected; there is no general Lua runtime
  or EVAL support. ASYNC flush currently completes synchronously.

Sorted-set ranges and pops currently sort all members in memory (O(n log n)).
ZADD INCR/GT/LT, BYLEX, ZINCRBY, ZSCAN and HSCAN are unsupported.
Set scans use stable hash buckets and keep no per-client cursor state.
Pages and cursor values differ from Redis's internal table layout. Members
present throughout a full scan are visited despite other additions/removals;
scans are not snapshots. Set membership changes now cost O(log n).

Each database has its own lock. A shared execution gate allows ordinary
commands to run concurrently and gives EXEC exclusive access across all
databases, script-cache commands and expiry sweeps. No locks cross async waits.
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
It resets Sidekiq's process-cleanup throttle for repeatable cleanup checks.
Worker/poller threads are not started. Full worker startup and full
retry/dead-job flows remain unverified.

The Tokio listener uses one task per connection. Defaults are 64 MiB
per request and 65536 arguments. Override with `--bind`, `--max-frame`
(bytes) and `--max-args`. Run the optional loopback test with
`cargo test --test resp -- --ignored`.

```sh
cargo run -- --version
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

To count commands in a local Sidekiq test run captured with Redis MONITOR:

```sh
cargo run --example commands < sidekiq-commands.log
```

The capture is ignored by Git and isn't needed to build or test.

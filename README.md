# kiqme

[Project handoff and architecture](docs/handoff.md)

Rust 2024 server for exploring Sidekiq Redis compatibility. Run `cargo run`
to listen on 127.0.0.1:6380. The server accepts pipelined RESP2/3 commands.
Data lives in memory and is lost on restart. There is no authentication.

## Supported command subset

- Connection and database commands: HELLO 2/3, CLIENT SETINFO, PING, ECHO,
  SELECT (0–15), FLUSHDB.
- Keys: TYPE, EXISTS, DEL, UNLINK (synchronous), EXPIRE and PEXPIRE
  (NX or XX), TTL, PTTL, PERSIST.
- Strings: SET (NX or XX, EX or PX), GET, MSET, MGET, INCR, INCRBY.
- Lists: LPUSH, RPUSH, LPOP and RPOP (single element), LLEN, LINDEX,
  LRANGE, LREM, BRPOP (multiple queues, fractional seconds, 0 waits indefinitely).
- Sets: SADD, SREM, SCARD, SISMEMBER, SMEMBERS.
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
ZADD INCR/GT/LT, BYLEX, ZINCRBY and ZSCAN are unsupported.

Each database has its own lock. Expired keys are removed on access and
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
The script checks the supported Lua source and its SHA1 against Sidekiq.
Full worker startup, retry/dead-job flows and transactions remain unverified
or unsupported.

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

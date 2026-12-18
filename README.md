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

Each database has its own lock. Expired keys are removed on access and
by a one-second sweep. Blocked consumers check queues in argument order.
Competing consumers have no guaranteed wake order.

## Running and testing

With kiqme running and Sidekiq's Ruby dependencies installed, run
`ruby -I../sidekiq/lib examples/sidekiq_smoke.rb` to enqueue and fetch a job
on a unique local queue. This exercises the immediate job path only.
Worker startup, scheduled jobs, retries and transactions remain unsupported.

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

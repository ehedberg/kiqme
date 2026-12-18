# kiqme project handoff

## Checkpoint · December 18, 2026

**Immediate jobs work end to end.** Eric ran the unmodified Sidekiq 8.1.9
client and BasicFetch against kiqme over localhost TCP. The smoke test
verified queue name, JID and arguments. It fetches the job without running
its Ruby method. Full worker boot, scheduled promotion, retries and the
Sidekiq test suite against kiqme are still unverified or unsupported.

The [README](../README.md) lists the implemented command subset. The initial
checkout was on main with no commits at this checkpoint. A fresh clone
cannot recover untracked files. Check the current working tree before
assuming anything is missing.

## Reproduce the baseline

Run from the kiqme root. The development machine used Homebrew Rust 1.100.1,
edition 2024, Tokio and bytes. The reference source was the sibling Sidekiq
checkout at 9256a7d9 with redis-client 0.32.0.

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
cargo test --test resp -- --ignored
cargo run
```

The regular suite had nine passing tests and one ignored TCP test.
The explicit ignored test binds an ephemeral loopback port. In another
terminal, with the server listening on its default 127.0.0.1:6380, run

```sh
redis-cli -p 6380 -3 PING
ruby -I../sidekiq/lib examples/sidekiq_smoke.rb
```

Expect PONG and a line beginning with `Fetched`. The script uses a unique
queue in database 0 and cleans up its list and queue registration. Use
a disposable kiqme process. There is no authentication or persistence.

If Ruby cannot find the gems, the local rbenv Ruby 4.0.7 installation
had the dependencies. Try `RBENV_VERSION=4.0.7 rbenv exec ruby -I../sidekiq/lib examples/sidekiq_smoke.rb`.
The system Homebrew Ruby had a different gem set.

Session permissions can vary. Recheck loopback access in a new session.
If sockets are denied, the ordinary tests use Tokio duplex streams and
still exercise the server. If crates.io is unavailable, use Cargo's
`--offline` flag with the populated cache. Report TCP checks separately.

## How a job moves through the server

1. [main.rs](../src/main.rs) creates one shared Store, starts a one-second
   expiry sweep and spawns a Tokio task per TCP connection.
2. [server.rs](../src/server.rs) owns the connection's protocol version
   (initially RESP2), selected DB (initially 0), decoder and buffers.
   The Ruby client negotiates HELLO 3 and sends CLIENT SETINFO metadata.
   SETINFO is acknowledged without retaining metadata.
3. [resp.rs](../src/resp.rs) incrementally decodes arrays of bulk strings.
   On incomplete input, retain the buffer and append more bytes. On success,
   arguments borrow the buffer until dispatch completes. Advance by exactly
   the consumed length. Malformed frames produce a protocol error and close.
   Stored values own their bytes. Replies are encoded for the connection's
   negotiated protocol.
4. Sidekiq's `lib/sidekiq/client.rb` registers the queue with SADD queues
   and pushes JSON via LPUSH queue:NAME. [store.rs](../src/store.rs) uses
   16 independently locked databases with byte keys, optional monotonic
   deadlines and string, deque or set values. Access also removes expired keys.
5. `lib/sidekiq/fetch.rb` calls BRPOP with ordered queue keys and a timeout.
   The server flushes earlier replies before waiting. Under one database lock,
   the store checks queues in order and pops from the right. It subscribes to
   notifications before checking and drops the lock before waiting. A push
   wakes all waiters in that database. They race to recheck the queues.
   FIFO job order does not imply fairness between consumers.

The server reads ahead during BRPOP to detect disconnects. EOF cancels the
wait, including a client half-close. Buffered follow-up requests execute
after the blocking reply. See [store tests](../tests/store.rs) for producer
and consumer behavior and [RESP tests](../tests/resp.rs) for framing,
negotiation and pipelines.

## Evidence and next steps

The optional local capture came from the Sidekiq suite running against
Redis. It includes 36,406 records and 56 distinct command names. Recount with

```sh
cargo run --example commands < sidekiq-commands.log
```

ZADD accounts for 22,245 records and ZPOPMIN for 1,508. Test setup and
commands executed inside scripts can skew frequencies. These counts
describe the test run, not production throughput or compatibility.

**Suggested next milestone — scheduled jobs.** No implementation strategy
for sorted sets or scripting has been chosen.

1. Inspect `../sidekiq/lib/sidekiq/{client,scheduled,job_retry,api}.rb`.
   Start with ZADD, ZCARD, ZRANGE, ZREM and ZPOPMIN. Check score updates,
   equal-score byte ordering, negative ranks, BYSCORE bounds, LIMIT,
   WITHSCORES response shapes and removal of empty keys against Redis.
2. Treat promotion as a separate atomic operation. In this checkout,
   scheduled.rb loads LUA_ZPOPBYSCORE with SCRIPT LOAD and calls EVALSHA.
   It finds one due member with ZRANGE BYSCORE LIMIT and removes it with
   ZREM. ZPOPMIN alone could consume a future job. Decide how to support
   that script and NOSCRIPT recovery before claiming scheduler compatibility.
3. Test two pollers racing for one due job while a future job stays put.
   Then extend the Ruby smoke test to schedule, promote and fetch a job.
   Retry insertion uses the retry sorted set. Dead-job cleanup also uses
   MULTI/EXEC and range removal.

Other gaps include hashes, transactions, scanning, metrics and INFO.
Check the actual worker startup path before prioritizing them. The current
HELLO reports kiqme's own version. Redis version checks may need attention.

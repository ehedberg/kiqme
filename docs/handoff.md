# kiqme project handoff

## Checkpoint · December 18, 2026

**Immediate and scheduled jobs work end to end.** The Ruby smoke test uses
unmodified Sidekiq 8.1.9 client, Scheduled::Enq and BasicFetch over TCP.
It verifies queue name, JID and arguments without running the Ruby job method.
It also flushes the script cache between promotions and verifies Sidekiq's
NOSCRIPT reload/retry, while leaving a future job scheduled. Full worker
boot and retry/dead-job flows remain unverified or unsupported.
Eric reported the sorted-set milestone reduced Sidekiq suite results from
30 failures / 258 errors to 22 failures / 196 errors; the full suite has
not been rerun for the scripting milestone.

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

The regular suite now has 16 passing tests and one ignored TCP test.
The explicit ignored test binds an ephemeral loopback port. In another
terminal, with the server listening on its default 127.0.0.1:6380, run

```sh
redis-cli -p 6380 -3 PING
ruby -I../sidekiq/lib examples/sidekiq_smoke.rb
```

Expect PONG, three `Fetched` lines and a promotion/NOSCRIPT verification
message. The script uses a unique queue, cleans up its own scheduled members,
list and queue registration, and accepts a REDIS_URL override. Use a
**disposable kiqme process**: it operates on the global schedule set and
flushes the shared script cache. There is no authentication or persistence.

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

**Sorted-set milestone implemented.** ZADD (NX/XX/CH), ZCARD, ZRANGE
(rank/BYSCORE, REV, LIMIT, WITHSCORES), ZREM, ZPOPMIN and both rank/score
range removals are available. Members map to normalized, non-NaN f64 scores;
range/pop operations sort by score and member bytes under the database lock.
This is O(n log n) per query/pop with O(n) temporary storage, suitable for
compatibility development rather than a production scheduler. Empty sets
remove their keys; updates preserve expiry. RESP2 scored replies are flat;
RESP3 uses nested pairs with doubles. ZINCRBY, ZSCAN, BYLEX and ZADD
INCR/GT/LT remain unsupported.

Validation compared 618 command replies with local Redis across RESP2/3,
including binary ties, updates, reverse/exclusive ranges, removal, empty
keys, infinities and scientific score notation. The permanent wire tests
cover ranges, errors, expiry, conditions and scored response shapes.

**Scheduler scripting milestone implemented.** `scripts/sidekiq_zpopbyscore.lua`
contains the exact Sidekiq Lua constant. SCRIPT LOAD compares source bytes,
returns its precomputed SHA1 and marks the script loaded in a server-wide
cache shared by cloned Stores. SCRIPT EXISTS and SCRIPT FLUSH (plain, SYNC
or ASYNC) inspect/clear that cache. ASYNC currently clears synchronously.
FLUSHDB leaves the cache intact. EVALSHA returns NOSCRIPT for missing hashes;
Sidekiq reloads and retries. The Ruby smoke test checks source and digest
against the adjacent Sidekiq checkout, so upstream script changes fail clearly.

EVALSHA accepts exactly one key and one score argument for this script. It
runs native ZRANGE BYSCORE LIMIT 0 1 and ZREM under a single database lock,
with no async waits. Script lookup releases its cache lock before taking the
database lock; a resolved invocation may finish after a concurrent flush.
Missing/no-due results use RESP2/3 nulls. Expiry, score validation and type
errors reuse the native command behavior; Lua stack/error decoration is not
emulated. Unsupported source bytes are rejected at LOAD. General Lua, EVAL,
SCRIPT KILL/DEBUG and arbitrary scripts remain unsupported.

Wire tests cover the cache lifecycle across connections/databases, FLUSHDB,
argument errors, expiry, RESP2/3 results and two concurrent pollers racing
for one due member while a future member stays put (20 rounds). The extended
Ruby smoke passed against a disposable server, including cache recovery.

Next steps: use remaining Sidekiq suite failures to prioritize transactions,
hashes or additional sorted-set forms. Retry insertion already uses ZADD,
but full retry/dead-job cleanup also needs MULTI/EXEC. Keep changes guided by
actual call sites and observable wire behavior.

Other gaps include hashes, transactions, scanning, metrics and INFO.
Check the actual worker startup path before prioritizing them. The current
HELLO reports kiqme's own version. Redis version checks may need attention.

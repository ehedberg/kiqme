# Redis command compatibility

## Optional enqueue-only recovery

With [`--recovery-mode enqueue`](operations.md#recovery-modes) enabled, AUTH, HELLO,
CLIENT SETINFO, PING and SELECT work during startup. Only these writes are
accepted, with one or more values or pairs per command.

- `SADD queues member ...`
- `LPUSH queue:<name> value ...`
- `ZADD schedule score member ...` with finite scores and no options

The integer reply counts submitted values or pairs, including duplicates.
It cannot report the resulting length or the number of new members.
Sidekiq's `Client#raw_push` ignores these pipeline results and propagates
errors. Pipelines remain independent commands. BRPOP waits through recovery
with its original deadline and returns the usual RESP2 null array or RESP3
null on timeout. Other data commands and MULTI return LOADING.

If MULTI returns LOADING, the connection rejects every following command
through the next argument-free EXEC or DISCARD, inclusive. This also applies
if recovery finishes mid-pipeline. No queued operation executes. A client
that sent MULTI alone should send DISCARD or reconnect before retrying.

## Full recovery

`--recovery-mode full` adds these behaviors during replay.

- INFO reports `loading:1`, the compatibility version and the memory policy.
  Authentication and the existing connection limits still apply.
- Worker registration, cleanup, work hashes, process signals, iteration state,
  counters and metrics use the companion database. Heartbeats consume the
  oldest unexpired signal in their transaction. Expiry clocks keep running.
- The Busy page can read live work and process details. SSCAN on queues,
  LLEN on queue keys and ZCARD on schedule, retry and dead use saved data.
  A maintenance sweep saves changed totals about once a second. Counts
  can lag or be zero before the first successful sweep.
  LINDEX on the default queue at -1 returns null during recovery. This keeps
  the shared statistics query from reading a job before publication.
- SCRIPT LOAD accepts the normal scheduler scripts. EVALSHA on schedule and
  retry returns null for an available script until the primary is ready.
  BRPOP keeps its deadline. Neither path delivers jobs early.
- RPUSH on a queue and a single score/member ZADD on retry join the producer
  commands. Their replies count submitted values. The dead job transaction
  (ZADD followed by score and rank trims) is one replay record. Its temporary
  EXEC reply is `[1, 0, 0]`. Actual trim counts depend on the recovered data.
- MULTI queues commands under normal size limits. EXEC accepts worker
  transactions or complete groups of supported job writes. Unsupported
  groups fail without applying a prefix, including across publication.

In every persistent mode, reserve `processes`, `process_cleanup`, `dear-leader`,
Sidekiq process identities and their `:work` and `-signals` keys, and the
`stat:`, `h|`, `j|` and `it-` prefixes for worker data. Keep worker and
primary keys in separate commands and transactions, including BRPOP.
A standard hostname:pid:nonce identity takes priority over a queue name.
An opaque identity can register only if its primary key is known to be
unused. New opaque identities may see LOADING until publication. Mixed groups and
transactional FLUSHDB are rejected. Standalone FLUSHDB clears both stores
in separate commits. A crash between commits can leave a partial flush.

## Normal operation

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
  two exact Sidekiq scheduler scripts: the [current ZRANGE BYSCORE version](../scripts/sidekiq_zpopbyscore.lua)
  and the [original ZRANGEBYSCORE version](../scripts/sidekiq_zpopbyscore_legacy.lua),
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
`kiqme_dataset_logical_peak_bytes`. See the [memory measurements](operations.md#monitoring-and-logging).
There is no eviction. INFO reports whether redb persistence is enabled and
whether durability is immediate or absent. Only INFO Keyspace enumerates entries;
INFO Memory reads maintained counters and OS statistics.

Sorted sets maintain a score and member index. The scheduler reads the first
entry and removes a due job in O(log n) time. General ranges walk from the
requested end, so large offsets and distant score bounds can take linear time.
Only selected rows are copied into the result.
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

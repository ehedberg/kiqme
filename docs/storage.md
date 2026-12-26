# Persistent storage

Run `cargo run -- --data ./kiqme.redb` to open or create a redb 5 database.
Without `--data`, the store remains in memory. The parent directory must
already exist. One kiqme process owns the database's exclusive writer lock;
opening the same file for a second writer fails. Invalid files, unsupported
schema versions and malformed records fail startup rather than resetting data.

## Storage schema 3

The persistent server owns a primary and a permanent `.ingress` companion.
Keep the pair together. A 4 KiB prefix records the companion ID and its
bitwise complement. Startup checks it before admission, then checks the
redb pair table after opening the primary. Snapshot files are plain redb.
First activation installs the prefix via an atomic replacement, so allow
space for a temporary copy of the restored primary.
The companion owns worker records, signals, metrics, saved cardinalities and the v2
ingress journal. Its journal entries contain a logical database byte and
one or more RESP commands. A transaction occupies one sequence number.
The primary commits its replay cursor with the corresponding mutations.

Schema 1 and 2 files require a fresh start. A completed snapshot embeds
the companion tables. On restore to a fresh path, kiqme copies those
tables into the new companion before committing the new identity.
See [recovery modes](operations.md#recovery-modes).

## Schema migration policy

Schema 3 (kiqme v0.2.0) is the first schema covered by our forward
upgrade commitment. Future releases must provide an upgrade path from
schema 3 and each subsequent released schema. Schemas 1 and 2 remain
unsupported. Storage schema numbers advance independently of kiqme
release versions and redb file format versions.

There is no migration command today. Introduce the migration framework
when schema 4 is needed, with these requirements.

- Apply handwritten Rust migrations in order, one schema version at a
  time. Keep released steps immutable. Correct mistakes in a new step.
- Commit each database's changes and corresponding version marker in
  the same transaction. A redb transaction cannot cover both files.
  For changes spanning the pair, use a crash-safe, resumable procedure
  or convert offline into a new pair while preserving the originals.
  Never serve a partially migrated pair.
- Provide a read-only check for pending steps. Require an explicit
  offline migration for expensive or irreversible changes. Document
  backup, disk space, downtime and recovery requirements in release notes.
- Keep rejecting unknown newer schemas without modifying the data.
  Migrations are forward-only. To roll back, restore the pre-upgrade
  pair together with the previous server. Writes made after the backup
  will be absent.
- Test upgrades with data written by released servers. Verify the full
  chain from schema 3, restart after migration, and test interruption
  and recovery for changes spanning both files.

## Direct lists

This branch replaces resident persistent list payloads with direct redb access.
Memory mode keeps the deque implementation. Other persistent types retain their
resident working sets and before-image/diff handling. Schema-1 files are rejected;
there is no migration or downgrade path. Use disposable files for comparisons.
The historical schema-1 layout and journal below describe the baseline, not the
list path on this branch. See [measurements](direct-lists-benchmark.md).

`kiqme_records` still holds non-list values and key metadata. Persistent list
metadata uses value-type tag 6, followed by the existing expiry encoding, then
length (u64), payload-byte count (u64), left position (i128) and right position
(i128), all big-endian. `kiqme_list_elements` is a shared byte-key/byte-value table:
keys are database (u8), Redis-key length (u32 big-endian), Redis-key bytes, and
ordered signed i128 position (sign bit flipped); values are opaque payloads.
Empty lists have neither metadata nor elements. The stored count and endpoints
support holes after LREM; no per-element rank index is maintained.

Each command group lazily opens one redb write transaction. List commands read
and mutate its element table directly, seeing earlier uncommitted list writes.
At group completion, metadata and other value-type diffs are applied to this
same transaction. Immediate commit precedes all replies and release of the
execution gate. Unchanged reads abort their storage transaction without a durable
commit. Cached list metadata has a small before-image; abort restores that
metadata while redb aborts element writes. Storage errors are latched separately
from Redis command errors, abort the group, suppress replies and fail the store
closed until reopen. Ordinary Redis runtime errors still permit other successful
EXEC commands to commit.

Deletion, replacement, expiry and FLUSHDB remove element ranges in the active
transaction. Drain/recreate can reuse positions safely. BRPOP still checks in
argument order through the writer and waits for notifications with no transaction
or lock held. LPUSH/RPUSH check position exhaustion before any inserts.

LLEN uses metadata. LINDEX/LRANGE walk from the nearer endpoint and copy only
returned payloads; deep pages remain O(distance + returned elements), unlike the
resident deque. LREM scans in the requested direction, collecting only matching
record keys before deletion; an unbounded removal may allocate O(matches) keys.
Deleting/expiring a large list still costs work proportional to its records and
holds the writer while doing so. Deep pagination also holds the shared persistent
execution gate, delaying producers/consumers on unrelated queues.

Startup loads list metadata and checks endpoint existence, not all list payloads.
redb's existing full integrity check remains enabled, so startup still performs
work proportional to stored pages. It does not audit every list's logical count
or payload-byte total against interior elements. Invariant failures detected
during access fail closed; an offline full logical audit is future work. redb's
cache defaults to 16 MiB (configurable with --cache-bytes), so this removes duplicated resident
payloads, not all storage-related RAM use. The [capacity gate](memory-capacity.md) exercises lists larger than the container's
memory limit. Cold-host-cache behavior and datasets exceeding host RAM remain
separate experiments.

## Startup I/O

The page-cache budget is configurable with `--cache-bytes` or
`Store::open_with_cache`, default 16 MiB. It excludes key/non-list working sets,
connection/transaction/reply buffers, allocator metadata, and temporary startup I/O.
Cache sweeps and matched recovery measurements are in [the startup report](startup-benchmark.md).

During the exclusive-writer open only, a StorageBackend decorator groups small
reads into eight 256 KiB aligned windows (2 MiB of data). redb still traverses
and checks every requested page and rebuilds allocator state. Native FileBackend
writes, set_len, sync_data, close and every range-lock method are delegated;
startup writes/resizes invalidate all windows, including failed/partial writes.
A failed speculative neighbor read retries the exact requested span, never
publishing partial data or suppressing requested-range errors. Windows are
released and disabled immediately after redb open, before loading the working
keyspace or serving commands. Runtime I/O bypasses those windows. This does not
change the schema or Immediate durability/reply boundary. Other redb concurrency
modes would require a coherence audit; the store continues using ExclusiveWriter.

## Commit boundary and recovery

redb is the durable source of truth. Startup checks file integrity and loads
non-list values plus list metadata into an in-memory working set. A bounded writer groups persistent
requests under the store's exclusive execution gate. Before-images of affected cached entries stage non-list and list-metadata
mutations; list elements change directly in the active redb transaction; changed records commit with `Durability::Immediate`
before the gate is released or any command reply is sent. A group shares one
disk transaction. All queued commands in EXEC remain indivisible, including SELECT across databases. Runtime
command errors retain Redis's semantics: successful operations in the EXEC
still commit together, without rolling them back because another command failed.
The native scheduler due-pop and BRPOP removals have the same durable boundary.

Storage/serialization/commit failure rolls back the working set, discards the
reply, wakes blocked consumers and makes the store unavailable until reopen.
Connections close instead of receiving success for an uncertain commit.
If an I/O failure happens after the disk commit became durable, a caller may
not know whether the operation committed; restart recovers the redb state.
There is no automatic retry or fallback to in-memory operation.

Persistent request dispatch and immediate BRPOP checks run on a dedicated
writer thread. Database open/recovery and expiry sweeps use Tokio blocking
workers. No execution/database mutex guard crosses an async wait. Memory mode keeps its existing synchronous command dispatch.
Script caches, selected DBs, protocol state and queued/unexecuted transactions
are ephemeral. Script callers recover through NOSCRIPT after restart.

TTL deadlines are stored as absolute Unix-epoch nanoseconds, not remaining
TTL durations. Runtime expiry also uses wall-clock time; blocking-pop timeouts
remain monotonic. Downtime counts toward expiry, updates preserve the same
deadline, and expired records are removed durably on startup/access/sweeping.

## Mutation boundaries and command families

Command handlers receive a `store::keyspace::Keyspace` view rather than a mutable
HashMap. Insert, mutable entry access, replacement, removal and clearing record
before-images at those mutation boundaries. Expiry on access, INFO, SCAN and
background sweeping uses the same removal path. There is no command-name,
affected-key-position or read/write table in persistence. Native scheduler and
BRPOP operations inherit journaling from the mutations they actually perform.

Each sorted set keeps a member lookup and a B-tree ordered by score and
member bytes. Both indexes share the member payload. The tree takes additional
RAM and is rebuilt when loading the existing tag 5 records.

For existing sorted sets the write group remembers the first score of each
touched member (or its absence). Commit compares those scores with the final
values and writes only changed member records. Rollback restores both indexes
and byte counts. If the group later changes the deadline, removes the last
member or replaces the key, it reconstructs the original entry from the
current set and those saved scores before switching to whole-key journaling.
New keys use whole-key journaling throughout their creation group.

Ordinary mutable entry access captures the original full value, including
only the small metadata value for direct lists. The expiry setter exposes only
the deadline field, preserving metadata-only list changes. Typed persistent list writes
use the active redb transaction and handle creation, last-element removal and
recreation within that boundary. The view exposes immutable map access but no
`DerefMut`; command-family executors receive typed values, not the raw database.
Loading, rollback and commit-time journal cleanup remain explicit internal paths.

Family modules parse typed key, string, list, set, hash and sorted-set operations.
Collection read operations take immutable values; writes use journaled mutable
access. Bitfield operations derive their access from their parsed actions.
Cursor parsing stays before lookup; collection-scan option parsing deliberately
stays after existence/type checks, matching its existing Redis behavior. The
store retains database locking, expiry, type checks, collection creation/removal
and notifications. Transaction queuing still checks command existence/arity
separately from execution-time value/option validation.

EXPIRE/PEXPIRE options validate before key lookup and before the TTL's integer
parse. Unknown options produce `ERR Unsupported option NAME` even for missing
or expired keys; successful commands in an EXEC with such runtime errors still
commit. Dynamic error replies use the same RESP2/3 error-line encoding and
newline rejection as static errors.

## Group commit and pipelines

Each connection submits up to 64 complete, already-buffered requests or roughly
256 KiB per envelope. A single larger request remains intact, subject to the
configured frame limit. Persistent socket reads accept up to 64 KiB at a time;
there is no wait for an incomplete pipeline to arrive. Selected database,
RESP version and transaction state advance in request order.

The writer coalesces up to 128 envelopes or 512 KiB of charged request bytes,
waiting at most 100 microseconds for more arrivals. A larger envelope executes
alone. The queue holds at most 128 waiting envelopes; a 4 MiB weighted budget
also covers admitted queued/active request bytes and carried transaction queues.
One oversized envelope consumes the entire budget. These are batching and
backpressure bounds, not a total process memory limit: decoded connection
buffers, envelopes awaiting admission, queued transactions on idle clients,
replies, working-set snapshots and redb caches consume additional memory.

Before-images are captured once per touched cached key across the group;
list edits change element records directly in the redb transaction. Commands execute sequentially and replies are encoded in order, then the group's final
record changes commit with `Durability::Immediate`. Only after commit succeeds
are any replies released, including reads that observed those writes. This can
coalesce repeated updates to the same record. A storage failure rolls back the
whole group and closes affected requests without successful acknowledgements.
Unacknowledged work may still commit if a connection disappears during execution.

EXEC never splits across groups or interleaves with another client's commands.
Its expiry timestamp remains fixed for the whole transaction; ordinary requests
refresh their timestamp individually. BRPOP forms a pipeline barrier: earlier
replies flush before waiting, and later requests on that connection execute
only after the pop returns. Each immediate queue check/removal goes through the
writer, but timeout/notification waits stay outside it. Pops are durable before
their replies. BRPOP within EXEC remains an immediate, nonblocking check.

The writer holds only a weak reference while idle, allowing the last Store to
close the database and release its file lock. In-memory mode retains direct
synchronous dispatch. Background expiry sweeps serialize through the execution
gate and commit independently.

## Historical baseline: version 1 record layout

`kiqme_schema` contains key 0, value 1. `kiqme_records` is a byte-key/byte-value
table. Its keys contain: database number (u8), Redis key length (u32 big-endian),
Redis key bytes, record tag (u8), then the entry identity bytes.

| Tag | Record | Identity | Value |
| --- | --- | --- | --- |
| 0 | Key metadata | empty | Value type plus optional absolute expiry |
| 1 | String/bitfield | empty | Raw string bytes |
| 2 | List element | Ordered signed 128-bit position | Raw element bytes |
| 3 | Hash field | Raw field bytes | Raw value bytes |
| 4 | Set member | Raw member bytes | Empty |
| 5 | Sorted-set member | Raw member bytes | IEEE-754 score bits, big-endian |

Metadata expiry is encoded as a presence byte followed, when present, by a
u128 big-endian count of nanoseconds since the Unix epoch. List positions
encode their i128 bits with the sign bit flipped so byte ordering matches
numeric ordering. Pushes assign a position outside the current endpoints;
pops/removals preserve surviving positions. Baseline collection changes write only the
changed entry records, not a serialized collection blob. Replacing a key's
type or deleting it removes its old entry records in the same transaction.

## Current limits

Non-list working sets and all key metadata must fit in RAM. Persistent list
payloads use redb pages/cache; returned payloads still need reply memory. Persistent commands, including reads,
are serialized through the execution gate. Set/hash mutations still
clone/diff touched collections, costing O(collection size) even when only one
disk record changes. Large strings remain single records. Expiry sweeping
examines cached key metadata. Startup loads non-list contents and list metadata;
the redb integrity check still examines stored pages.
[On-demand backups](operations.md#on-demand-backups) stream both records and
list elements from both databases into a temporary schema-3 file.
The server opens both read transactions under the execution gates and
releases the gates before copying.
The destination commits in roughly 8 MiB batches (large records can exceed
this) with a separate 16 MiB cache. The reader pins old pages until copying
finishes. Only the closed, synced database is published without replacement.
A crash can leave a temporary file. No Redis backup command is exposed.

There is no replication, migration tool, encryption or automatic
compaction. INFO labels engine/durability and reports logical dataset memory,
not disk size or allocator usage.

### Historical baseline: incremental lists

LPUSH/RPUSH/LPOP/RPOP, including BRPOP checks, record only changed element IDs
and their original/final values. A group journals each ID once and folds later
changes into its final value, including drain/recreate and position reuse.
With k distinct touched IDs, each edit costs O(log k) journal work; commit
preparation visits those k entries plus the touched payload bytes, independent
of the surviving queue's length. redb still pays its normal
index/commit costs. Newly created lists write their new elements in full.
Positive EXPIRE/PEXPIRE and PERSIST update metadata without visiting elements.

Payloads are ordinary owned byte vectors in both storage modes. A persistent
group attaches one shared journal per touched list; in-memory lists carry no
active journal and pops return the owned element directly. There is no
per-element reference counting. The journal survives removal of an empty key,
and reattaches when a later push recreates that key in the same group. Successful
commits detach it before replies are released. The disk schema is unchanged.

LREM still scans the queue to find matches, journaling only removed elements.
Whole-key replacement/removal, FLUSHDB and actual expiry can affect every disk
record, so they retain full-value preparation. If such an operation follows
incremental edits, promotion reconstructs the group's original list before
using the general diff. Failed-group rollback can rebuild the complete original
queue in O(n log n); this is a recovery path, outside normal successful endpoint
operations. All journal and database locks stay out of async waits.

This preserves queued data across kiqme crashes; it does not add reliable
worker recovery after Sidekiq BasicFetch has removed a job from its queue.

## Tests

`cargo test --all-targets` includes reopen/TTL/transaction/record-diff tests,
direct-list/reference-model tests, mutation-boundary commit/rollback tests,
read-only snapshot guards, expiry validation/precedence, commit-failure injection,
paused-commit/grouping tests and Unix subprocess
SIGKILL tests. The kill tests check acknowledged writes and pipelines, discarded
queued commands and all-or-nothing cross-database EXEC recovery while a child repeatedly commits transactions.
Run `cargo test --test persistence -- --ignored` separately for the real
`--data` server's loopback TCP/SIGKILL/restart check. CI runs both storage
modes against baseline and rolling Sidekiq, including both Ruby smokes.

See [group commit benchmarks](group-commit-benchmark.md) and
[incremental list benchmarks](list-journal-benchmark.md) for measurements.

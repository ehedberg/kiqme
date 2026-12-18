# Persistent storage

Run `cargo run -- --data ./kiqme.redb` to open or create a redb 5 database.
Without `--data`, the store remains in memory. The parent directory must
already exist. One kiqme process owns the database's exclusive writer lock;
opening the same file for a second writer fails. Invalid files, unsupported
schema versions and malformed records fail startup rather than resetting data.

## Commit boundary and recovery

redb is the durable source of truth. Startup checks file integrity and loads
the dataset into an in-memory working set. A bounded writer groups persistent
requests under the store's exclusive execution gate. Before-images of affected keys
stage the mutations; changed records commit with `Durability::Immediate`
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

## Group commit and pipelines

Each connection submits up to 64 complete, already-buffered requests or roughly
1 MiB per envelope. A single larger request remains intact, subject to the
configured frame limit. Persistent socket reads accept up to 64 KiB at a time;
there is no wait for an incomplete pipeline to arrive. Selected database,
RESP version and transaction state advance in request order.

The writer coalesces up to 128 envelopes or 8 MiB of charged request bytes,
waiting at most 100 microseconds for more arrivals. A larger envelope executes
alone. The queue holds at most 128 waiting envelopes; a 64 MiB weighted budget
also covers admitted queued/active request bytes and carried transaction queues.
One oversized envelope consumes the entire budget. These are batching and
backpressure bounds, not a total process memory limit: decoded connection
buffers, envelopes awaiting admission, queued transactions on idle clients,
replies, working-set snapshots and redb caches consume additional memory.

Before-images are captured once per touched key across the group. Commands
execute sequentially and replies are encoded in order, then the group's final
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

## Version 1 record layout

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
pops/removals preserve surviving positions. Collection changes write only the
changed entry records, not a serialized collection blob. Replacing a key's
type or deleting it removes its old entry records in the same transaction.

## Current limits

The entire working set must fit in RAM. Persistent commands, including reads,
are serialized through the execution gate. Mutations clone/diff the touched
collections in memory, so list/set/hash/sorted-set mutation preparation is
O(collection size) even when only one disk record changes. List snapshots share
immutable element payloads and merge ordered identities without encoding
unchanged elements; they still copy/scan the list container per group. Large
strings are single records. Full collection replacement/removal necessarily affects all
its records. Expiry sweeping examines the working set, and startup loads it
all; neither is a disk-streaming implementation. There is no replication, backup command, migration tool, encryption or automatic compaction.
INFO labels the engine/durability and continues reporting logical dataset
memory, not disk size or allocator usage.

This preserves queued data across kiqme crashes; it does not add reliable
worker recovery after Sidekiq BasicFetch has removed a job from its queue.

## Tests

`cargo test --all-targets` includes reopen/TTL/transaction/record-diff tests,
commit-failure injection, paused-commit/grouping tests and Unix subprocess
SIGKILL tests. The kill tests check acknowledged writes and pipelines, discarded
queued commands and all-or-nothing cross-database EXEC recovery while a child repeatedly commits transactions.
Run `cargo test --test persistence -- --ignored` separately for the real
`--data` server's loopback TCP/SIGKILL/restart check. CI runs both storage
modes against baseline and rolling Sidekiq, including both Ruby smokes.

See [group commit benchmarks](group-commit-benchmark.md) for measured throughput
and remaining collection-preparation costs.

use crate::persistence::OpenMode;
mod routing;
mod summary;
pub(crate) use routing::{Target, selected_db};
mod companion;
mod ingress;
pub(crate) use companion::journal_group;
mod recovery;
use ingress::Ingress;
pub use recovery::{RecoveryCoordinator, RecoveryOwner, StoreDiagnostics};
mod families;
mod keyspace;
use crate::resp::Reply::{self, *};
use keyspace::Keyspace;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    io,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::{Duration, SystemTime},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

// A synced redb file alone does not make its directory entry durable.
fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    std::fs::File::open(parent_dir(path))?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(crate) type Data = Vec<u8>;
#[derive(Clone)]
pub(crate) enum Value {
    String(Data),
    Hash(crate::hash::Hash),
    List(crate::list::List),
    DiskList(crate::disk_list::List),
    Set(crate::set::Set),
    SortedSet(crate::sorted_set::SortedSet),
}
impl Value {
    fn payload_bytes(&self) -> u64 {
        match self {
            Self::String(v) => v.len() as u64,
            Self::List(v) => v.payload_bytes() as u64,
            Self::DiskList(v) => v.bytes,
            Self::Set(v) => v.payload_bytes() as u64,
            Self::Hash(v) => v.payload_bytes() as u64,
            Self::SortedSet(v) => v.payload_bytes() as u64,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Hash(_) => "hash",
            Self::List(_) | Self::DiskList(_) => "list",
            Self::Set(_) => "set",
            Self::SortedSet(_) => "zset",
        }
    }
}
#[derive(Clone)]
pub(crate) struct Entry {
    pub(crate) value: Value,
    pub(crate) expires: Option<SystemTime>,
}
impl Entry {
    fn payload_bytes(&self, key: &[u8]) -> u64 {
        key.len() as u64 + self.value.payload_bytes()
    }

    fn new(value: Value) -> Self {
        Self {
            value,
            expires: None,
        }
    }
    fn live(&self, now: SystemTime) -> bool {
        self.expires.is_none_or(|t| t > now)
    }
}
#[derive(Default)]
struct Database {
    keys: Mutex<HashMap<Data, Entry>>,
    changed: Notify,
}
#[derive(Default, Clone)]
pub struct Store(pub(crate) Arc<Shared>);
#[derive(Default)]
pub(crate) struct Shared {
    ingress: Option<Ingress>,
    companion: OnceLock<Store>,
    full: bool,
    empty_at_bootstrap: bool,
    saved: [summary::Summary; 16],
    summary_dirty: AtomicBool,
    checkpoint: Mutex<()>,
    writer: OnceLock<crate::writer::Writer>,
    persistence: Option<crate::persistence::Persistence>,
    failed: AtomicBool,
    info: Arc<crate::info::Info>,
    execution: RwLock<()>,
    databases: [Database; 16],
    scripts: crate::scripts::ScriptCache,
}
const WRONG: Reply = Error("WRONGTYPE Operation against a key holding the wrong kind of value");
const NUMBER: Reply = Error("ERR value is not an integer or out of range");
const SYNTAX: Reply = Error("ERR syntax error");
const OK: Reply = Simple("OK");
use crate::command::integer as number;
enum BeforeImage {
    Full(Option<Entry>),
    SortedMembers(crate::sorted_set::Undo),
}

// Only constructed while the store's execution gate is held. This lets EXEC
// reuse ordinary dispatch without reacquiring the gate for each queued command.
pub(crate) struct Commands<'a> {
    store: &'a Store,
    now: Cell<SystemTime>,
    journal: RefCell<BTreeMap<(usize, Data), BeforeImage>>,
    disk: RefCell<Option<redb::WriteTransaction>>,
    disk_dirty: Cell<bool>,
    storage_error: RefCell<Option<io::Error>>,
}
impl Commands<'_> {
    pub(crate) fn metrics(&self) -> &crate::telemetry::Metrics {
        self.store.metrics()
    }
    fn with_disk<T>(
        &self,
        f: impl FnOnce(&redb::WriteTransaction) -> io::Result<T>,
    ) -> io::Result<T> {
        if self.storage_error.borrow().is_some() {
            return Err(io::Error::other("persistent transaction already failed"));
        }
        let mut disk = self.disk.borrow_mut();
        if disk.is_none() {
            *disk = Some(self.store.0.persistence.as_ref().unwrap().begin()?);
        }
        f(disk.as_ref().unwrap())
    }

    // Family execution returns Redis replies. Storage errors are latched separately:
    // the group aborts and no reply (including earlier reads) is acknowledged.
    fn storage_result<T>(&self, result: io::Result<T>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                if self.storage_error.borrow().is_none() {
                    *self.storage_error.borrow_mut() = Some(error);
                }
                None
            }
        }
    }
    fn delete_list(&self, db: usize, key: &[u8]) {
        self.disk_dirty.set(true);
        let result = self.with_disk(|tx| crate::disk_list::delete(tx, db, key));
        self.storage_result(result);
    }

    pub(crate) fn begin_command(&self) {
        // Memory dispatch already constructs one context per request. Only the
        // persistent writer reuses a context across multiple requests.
        if self.store.is_persistent() {
            self.now.set(SystemTime::now());
        }
    }

    fn record(&self, db: usize, key: &[u8], map: &HashMap<Data, Entry>) {
        if self.store.is_persistent() {
            self.journal
                .borrow_mut()
                .entry((db, key.to_vec()))
                .and_modify(|image| {
                    // Reconstruct the pre-group value before a whole-key change.
                    if let BeforeImage::SortedMembers(undo) = image {
                        let mut original = map[key].clone();
                        let Value::SortedSet(set) = &mut original.value else {
                            unreachable!()
                        };
                        undo.restore(set);
                        *image = BeforeImage::Full(Some(original));
                    }
                })
                .or_insert_with(|| BeforeImage::Full(map.get(key).cloned()));
        }
    }
    fn rollback(&self) {
        for ((db, key), image) in self.journal.borrow().iter() {
            let mut map = self.store.0.databases[*db].keys.lock().unwrap();
            let after_bytes = map.get(key).map_or(0, |entry| entry.payload_bytes(key));
            match image {
                BeforeImage::SortedMembers(undo) => {
                    let Value::SortedSet(set) = &mut map.get_mut(key).unwrap().value else {
                        unreachable!()
                    };
                    undo.restore(set);
                }
                BeforeImage::Full(Some(original)) => {
                    map.insert(key.clone(), original.clone());
                }
                BeforeImage::Full(None) => {
                    map.remove(key);
                }
            }
            let before_bytes = map.get(key).map_or(0, |entry| entry.payload_bytes(key));
            self.store
                .metrics()
                .dataset_change(after_bytes, before_bytes);
        }
    }
    fn timed_commit(&self, finish: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let start = std::time::Instant::now();
        let result = finish();
        self.metrics()
            .phase_result("commit", start.elapsed(), result.is_err());
        result?;
        self.metrics().commits.inc();
        Ok(())
    }

    fn commit(&self) -> io::Result<()> {
        let Some(disk) = &self.store.0.persistence else {
            // Startup writers share an ingress transaction across the group.
            if let Some(tx) = self.disk.borrow_mut().take() {
                self.timed_commit(|| tx.commit().map_err(io::Error::other))?;
            }
            return Ok(());
        };
        let mut changes = vec![];
        for ((db, key), image) in self.journal.borrow().iter() {
            let map = self.store.0.databases[*db].keys.lock().unwrap();
            match image {
                BeforeImage::SortedMembers(undo) => {
                    let Value::SortedSet(set) = &map[key].value else {
                        unreachable!()
                    };
                    crate::persistence::sorted_changes(*db, key, undo, set, &mut changes)?;
                }
                BeforeImage::Full(before) => {
                    if matches!(before.as_ref().map(|e| &e.value), Some(Value::DiskList(_)))
                        && !matches!(map.get(key).map(|e| &e.value), Some(Value::DiskList(_)))
                    {
                        self.delete_list(*db, key);
                    }
                    crate::persistence::diff(
                        *db,
                        key,
                        before.as_ref(),
                        map.get(key),
                        &mut changes,
                    )?;
                }
            }
        }
        if let Some(error) = self.storage_error.borrow_mut().take() {
            return Err(error);
        }
        if !changes.is_empty() || self.disk_dirty.get() {
            self.with_disk(|write| crate::persistence::apply(write, &changes))?;
            let tx = self.disk.borrow_mut().take().unwrap();
            self.timed_commit(|| disk.finish(tx))?;
            if self.companion().is_some()
                && self
                    .journal
                    .borrow()
                    .keys()
                    .any(|(_, k)| companion::summary_key(k))
            {
                self.store.0.summary_dirty.store(true, Ordering::Release);
            }
        }
        Ok(())
    }

    pub(crate) fn execute(&self, db: usize, cmd: &[u8], a: &[&[u8]]) -> Reply<'static> {
        self.store.execute(db, cmd, a, self)
    }
}
/// The file is visible in either case. A failed directory sync means the
/// directory entry may be lost on power failure.
#[derive(Debug)]
#[must_use]
pub enum SnapshotStatus {
    Synced,
    DirectorySyncFailed(io::Error),
}

impl Store {
    /// Blocking point-in-time backup of committed data to a new file.
    pub fn snapshot(&self, path: impl AsRef<Path>) -> io::Result<SnapshotStatus> {
        let disk = self
            .0
            .persistence
            .as_ref()
            .ok_or_else(|| io::Error::other("snapshot requires persistent storage"))?;
        self.checkpoint_summary()?;
        let views = if let Some(worker) = self.0.companion.get() {
            use redb::ReadableDatabase;
            let _primary = self.0.execution.read().unwrap();
            let _worker = worker.0.execution.read().unwrap();
            Some((
                disk.db.begin_read().map_err(io::Error::other)?,
                worker
                    .0
                    .persistence
                    .as_ref()
                    .unwrap()
                    .db
                    .begin_read()
                    .map_err(io::Error::other)?,
            ))
        } else {
            None
        };
        disk.snapshot(path.as_ref(), views, || {})
    }

    pub(crate) fn metrics(&self) -> &crate::telemetry::Metrics {
        &self.0.info.metrics
    }

    pub fn set_dropped_logs(&self, lines: usize) {
        self.metrics()
            .dropped_logs
            .set(lines.min(i64::MAX as usize) as i64);
    }

    /// Zero disables slow-operation diagnostics. The default is 100 ms.
    pub fn set_slow_operation_ms(&self, ms: u64) {
        self.metrics().set_slow_ms(ms);
    }

    /// Samples live keyspace counts under the execution gate. Memory peaks need no sampling.
    /// Run outside async executor threads.
    pub fn sample_metrics(&self) -> io::Result<()> {
        let _gate = self.0.execution.read().unwrap();
        if self.unavailable() {
            return Err(io::Error::other("store unavailable"));
        }
        self.dataset_sample(SystemTime::now());
        Ok(())
    }

    /// Encodes cached measurements without taking database locks.
    pub fn prometheus_metrics(&self) -> String {
        self.0
            .info
            .prometheus(self.is_persistent(), self.unavailable())
    }

    fn info(&self, sections: &[&[u8]], commands: &Commands<'_>) -> Reply<'static> {
        let keyspace = if crate::info::includes(sections, b"Keyspace") {
            self.dataset_sample(commands.now.get())
        } else {
            String::new()
        };
        self.0.info.reply(
            sections,
            &keyspace,
            self.is_persistent(),
            self.0.ingress.is_some(),
        )
    }

    fn dataset_sample(&self, now: SystemTime) -> String {
        let mut keyspace = String::new();
        let mut key_count = 0;
        let mut expiry_count = 0;
        for (i, db) in self.0.databases.iter().enumerate() {
            let keys = db.keys.lock().unwrap();
            let mut live = 0;
            let mut expires = 0;
            let mut ttl = 0u128;
            let companion = self
                .0
                .companion
                .get()
                .map(|s| s.0.databases[i].keys.lock().unwrap());
            let extra = companion.iter().flat_map(|m| m.iter()).map(|(_, e)| e);
            for entry in keys.values().chain(extra).filter(|entry| entry.live(now)) {
                live += 1;
                if let Some(end) = entry.expires {
                    expires += 1;
                    ttl += end.duration_since(now).unwrap_or_default().as_millis();
                }
            }
            key_count += live;
            expiry_count += expires as usize;
            if live > 0 {
                keyspace.push_str(&format!(
                    "db{i}:keys={},expires={expires},avg_ttl={}\r\n",
                    live,
                    ttl.checked_div(expires).unwrap_or(0)
                ));
            }
        }
        self.metrics().sample(key_count, expiry_count);
        keyspace
    }

    pub const DEFAULT_CACHE_BYTES: usize = 16 * 1024 * 1024;

    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_cache(path, Self::DEFAULT_CACHE_BYTES)
    }

    /// Open with a bounded redb page cache. This excludes working key metadata,
    /// non-list values, in-flight requests/replies, and storage allocator metadata.
    pub fn open_with_cache(path: impl AsRef<Path>, cache_bytes: usize) -> io::Result<Self> {
        Self::open_with_info(
            path.as_ref(),
            cache_bytes,
            Default::default(),
            OpenMode::Standalone,
        )
    }
    fn open_with_info(
        path: &Path,
        cache_bytes: usize,
        info: Arc<crate::info::Info>,
        mode: OpenMode,
    ) -> io::Result<Self> {
        let (persistence, databases) =
            crate::persistence::Persistence::open(path, cache_bytes, mode)?;
        Self::from_disk(
            persistence,
            databases,
            Shared {
                info,
                ..Default::default()
            },
        )
    }

    fn from_disk(
        persistence: crate::persistence::Persistence,
        databases: [HashMap<Data, Entry>; 16],
        base: Shared,
    ) -> io::Result<Self> {
        let shared = Shared {
            persistence: Some(persistence),
            ..base
        };
        for (db, keys) in shared.databases.iter().zip(databases) {
            let bytes = keys
                .iter()
                .map(|(key, entry)| entry.payload_bytes(key))
                .sum();
            shared.info.metrics.dataset_change(0, bytes);
            *db.keys.lock().unwrap() = keys;
        }
        let store = Self(Arc::new(shared));
        store.purge()?;
        Ok(store)
    }
    pub fn is_persistent(&self) -> bool {
        self.0.persistence.is_some()
    }

    /// Call after all producers have stopped. A disconnected BRPOP can drop
    /// its receiver while the writer still owns the database. A FIFO no-op
    /// replies only after that group has committed and released its Store.
    pub async fn drain_writer(&self) -> io::Result<()> {
        if let Some(writer) = self.0.writer.get() {
            writer.submit(1, |_| Ok(())).await?;
        }
        Ok(())
    }

    pub(crate) async fn submit<T: Send + 'static>(
        &self,
        bytes: usize,
        operation: impl FnOnce(&Commands<'_>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.0
            .writer
            .get_or_init(|| crate::writer::Writer::new(Arc::downgrade(&self.0)))
            .submit(bytes, operation)
            .await
    }

    pub(crate) fn with_commands<T>(
        &self,
        transaction: bool,
        f: impl FnOnce(&Commands<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        let run = || {
            if self.unavailable() {
                return Err(io::Error::other(
                    "persistent store unavailable; restart required",
                ));
            }
            let commands = Commands {
                store: self,
                now: Cell::new(SystemTime::now()),
                journal: RefCell::new(BTreeMap::new()),
                disk: RefCell::new(None),
                disk_dirty: Cell::new(false),
                storage_error: RefCell::new(None),
            };
            match f(&commands) {
                Ok(value) => match commands.commit() {
                    Ok(()) => Ok(value),
                    Err(error) => {
                        self.0.failed.store(true, Ordering::Relaxed);
                        self.metrics().storage_errors.inc();
                        tracing::error!(event = "storage_failure", error_kind = ?error.kind(), error = %error, restart_required = true, "storage commit failed; store unavailable");
                        commands.rollback();
                        for db in &self.0.databases {
                            db.changed.notify_waiters();
                        }
                        Err(error)
                    }
                },
                Err(error) => {
                    commands.rollback();
                    Err(error)
                }
            }
        };
        let start = std::time::Instant::now();
        if transaction || self.is_persistent() {
            let _gate = self.0.execution.write().unwrap();
            self.metrics().phase("gate", start.elapsed());
            run()
        } else {
            let _gate = self.0.execution.read().unwrap();
            self.metrics().phase("gate", start.elapsed());
            run()
        }
    }

    fn unavailable(&self) -> bool {
        self.0.failed.load(Ordering::Relaxed)
            || self
                .0
                .companion
                .get()
                .is_some_and(|w| w.0.failed.load(Ordering::Relaxed))
    }
    pub fn purge(&self) -> io::Result<()> {
        if let Some(worker) = self.0.companion.get() {
            worker.purge()?;
        }
        self.with_commands(false, |commands| {
            for (db, database) in self.0.databases.iter().enumerate() {
                let mut raw = database.keys.lock().unwrap();
                Keyspace::new(&mut raw, commands, db).purge();
            }
            Ok(())
        })?;
        if let Err(error) = self.checkpoint_summary() {
            tracing::warn!(event="summary_failure",%error,"will retry Busy statistics on the next sweep");
        }
        Ok(())
    }

    // A paired server keeps the same script cache across publication,
    // regardless of which store owns the script's key.
    fn scripts(&self) -> &crate::scripts::ScriptCache {
        &self.0.companion.get().unwrap_or(self).0.scripts
    }

    fn execute(
        &self,
        db: usize,
        cmd: &[u8],
        a: &[&[u8]],
        commands: &Commands<'_>,
    ) -> Reply<'static> {
        if cmd == b"INFO" {
            return self.info(a, commands);
        }
        if cmd == b"SCRIPT" {
            return self.scripts().execute(a);
        }
        if cmd == b"EVALSHA" {
            if a.len() < 2 {
                return Error("ERR wrong number of arguments for 'evalsha' command");
            }
            let Some(keys) = number(a[1]) else {
                return NUMBER;
            };
            if keys < 0 {
                return Error("ERR Number of keys can't be negative");
            }
            if keys as u64 > (a.len() - 2) as u64 {
                return Error("ERR Number of keys can't be greater than number of args");
            }
            // Cache lookup ends before taking a database lock. A concurrent flush
            // affects later lookups, not a script that has already resolved.
            if !self.scripts().contains(a[0]) {
                return crate::scripts::NOSCRIPT;
            }
            if keys != 1 || a.len() != 4 {
                return Error(
                    "ERR Sidekiq scheduler script requires one key and one score argument",
                );
            }
            let database = &self.0.databases[db];
            let mut raw = database.keys.lock().unwrap();
            let mut map = Keyspace::new(&mut raw, commands, db);
            let db = database;
            // Reuse the command behavior, including expiry, bounds and errors,
            // while holding one lock across both operations. Never await here.
            return match Self::locked(
                db,
                &mut map,
                commands.now.get(),
                b"ZRANGE",
                &[a[2], b"-inf", a[3], b"BYSCORE", b"LIMIT", b"0", b"1"],
            ) {
                Array(mut rows) => match rows.pop() {
                    Some(Owned(member)) => {
                        Self::locked(db, &mut map, commands.now.get(), b"ZREM", &[a[2], &member]);
                        Owned(member)
                    }
                    None => Null,
                    _ => unreachable!("ZRANGE returns bulk members"),
                },
                error => error,
            };
        }
        let database = &self.0.databases[db];
        let mut raw = database.keys.lock().unwrap();
        let mut map = Keyspace::new(&mut raw, commands, db);
        let db = database;
        let now = commands.now.get();
        if cmd == b"BRPOP" {
            let Some((timeout, keys)) = a.split_last().filter(|(_, keys)| !keys.is_empty()) else {
                return SYNTAX;
            };
            if std::str::from_utf8(timeout)
                .ok()
                .and_then(|s| s.parse().ok())
                .and_then(|n| Duration::try_from_secs_f64(n).ok())
                .is_none()
            {
                return Error("ERR invalid timeout");
            }
            for &key in keys {
                match Self::locked(db, &mut map, now, b"RPOP", &[key]) {
                    Null => (),
                    error if error.is_error() => return error,
                    job => return Array(vec![Owned(key.to_vec()), job]),
                }
            }
            return NullArray;
        }
        Self::locked(db, &mut map, now, cmd, a)
    }

    fn locked(
        db: &Database,
        map: &mut Keyspace<'_, '_>,
        now: SystemTime,
        cmd: &[u8],
        a: &[&[u8]],
    ) -> Reply<'static> {
        macro_rules! parsed {
            ($parse:expr,$method:ident) => {
                if let Some(operation) = $parse {
                    return match operation {
                        Ok((key, operation)) => map.$method(key, operation),
                        Err(error) => error,
                    };
                }
            };
        }
        if cmd == b"FLUSHDB" && a.is_empty() {
            map.clear();
            return OK;
        }
        if let Some(operation) = crate::keys::Op::parse(cmd, a) {
            return match operation {
                Ok(op) => map.keys(op, now),
                Err(error) => error,
            };
        }
        if let Some(operation) = crate::strings::Op::parse(cmd, a, now) {
            return match operation {
                Ok(op) => map.strings(op),
                Err(error) => error,
            };
        }
        if let Some(operation) = crate::list::parse(cmd, a) {
            return match operation {
                Ok((key, op)) => map.lists(key, op, db),
                Err(error) => error,
            };
        }
        parsed!(crate::set::parse(cmd, a), set);
        parsed!(crate::hash::parse(cmd, a), hash);
        parsed!(crate::sorted_set::parse(cmd, a), sorted_set);
        if matches!(cmd, b"BITFIELD" | b"BITFIELD_RO") {
            return map.bitfield(cmd, a);
        }
        if cmd == b"SCAN" {
            return map.scan(a);
        }
        if matches!(cmd, b"SSCAN" | b"HSCAN" | b"ZSCAN") {
            return map.scan_collection(cmd, a);
        }
        if a.is_empty() {
            SYNTAX
        } else {
            Error("ERR unknown command or wrong number of arguments")
        }
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::*;

    #[test]
    fn sorted_member_journal_preserves_first_scores_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.redb");
        let store = Store::open(&path).unwrap();
        store
            .with_commands(true, |c| {
                c.execute(0, b"ZADD", &[b"z", b"2", b"a", b"1", b"b", b"3", b"c"]);
                Ok(())
            })
            .unwrap();
        let bytes = store.metrics().dataset_memory().0;
        for replace in [false, true] {
            let result: io::Result<()> = store.with_commands(true, |c| {
                c.execute(0, b"ZINCRBY", &[b"z", b"4", b"a"]);
                c.execute(0, b"ZADD", &[b"z", b"0", b"a", b"1", b"new"]);
                c.execute(0, b"ZREM", &[b"z", b"b"]);
                assert!(matches!(
                    c.journal.borrow().get(&(0, b"z".to_vec())),
                    Some(BeforeImage::SortedMembers(_))
                ));
                if replace {
                    c.execute(0, b"ZREMRANGEBYRANK", &[b"z", b"0", b"-1"]);
                    c.execute(0, b"SET", &[b"z", b"other"]);
                    assert!(matches!(
                        c.journal.borrow().get(&(0, b"z".to_vec())),
                        Some(BeforeImage::Full(Some(_)))
                    ));
                }
                Err(io::Error::other("abort group"))
            });
            assert!(result.is_err());
            assert_eq!(store.metrics().dataset_memory().0, bytes);
            store
                .with_commands(false, |c| {
                    let Scored(rows) = c.execute(0, b"ZRANGE", &[b"z", b"0", b"-1", b"WITHSCORES"])
                    else {
                        panic!()
                    };
                    assert_eq!(
                        rows,
                        [
                            (b"b".to_vec(), 1.),
                            (b"a".to_vec(), 2.),
                            (b"c".to_vec(), 3.)
                        ]
                    );
                    Ok(())
                })
                .unwrap();
        }
        store
            .with_commands(true, |c| {
                c.execute(0, b"ZPOPMIN", &[b"z"]);
                c.execute(0, b"ZADD", &[b"z", b"4", b"a", b"3", b"\xff"]);
                c.execute(0, b"ZINCRBY", &[b"z", b"-1", b"a"]);
                Ok(())
            })
            .unwrap();
        drop(store);
        Store::open(&path)
            .unwrap()
            .with_commands(false, |c| {
                let Scored(rows) = c.execute(
                    0,
                    b"ZRANGE",
                    &[b"z", b"3", b"3", b"BYSCORE", b"REV", b"WITHSCORES"],
                ) else {
                    panic!()
                };
                assert_eq!(
                    rows,
                    [(vec![255], 3.), (b"c".to_vec(), 3.), (b"a".to_vec(), 3.)]
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn failed_commit_rolls_back_and_fails_closed_until_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.redb");
        let store = Store::open(&path).unwrap();
        store
            .with_commands(false, |c| {
                c.execute(0, b"SET", &[b"x", b"old"]);
                Ok(())
            })
            .unwrap();
        let info = store
            .with_commands(false, |c| Ok(c.execute(0, b"INFO", &[b"persistence"])))
            .unwrap();
        assert!(
            matches!(info,Owned(v) if std::str::from_utf8(&v).unwrap().contains("kiqme_persistence_enabled:1\r\nkiqme_storage_engine:redb\r\nkiqme_durability:immediate"))
        );
        store
            .0
            .persistence
            .as_ref()
            .unwrap()
            .fail_commit
            .store(true, Ordering::Relaxed);
        let result = store.with_commands(true, |c| {
            c.execute(0, b"SET", &[b"x", b"new"]);
            c.execute(1, b"SADD", &[b"set", b"member"]);
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(store.metrics().commits.get(), 1);
        assert_eq!(store.metrics().storage_errors.get(), 1);
        assert_eq!(store.metrics().dataset_memory(), (4, 13));
        assert!(
            store
                .prometheus_metrics()
                .contains("kiqme_store_available 0\n")
        );
        assert!(store.sample_metrics().is_err());
        assert!(
            matches!(&store.0.databases[0].keys.lock().unwrap().get(b"x".as_slice()).unwrap().value,Value::String(v) if v==b"old")
        );
        assert!(store.0.databases[1].keys.lock().unwrap().is_empty());
        assert!(
            store
                .with_commands(false, |c| Ok(c.execute(0, b"GET", &[b"x"])))
                .is_err()
        );
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert!(
            matches!(reopened.with_commands(false,|c|Ok(c.execute(0,b"GET",&[b"x"]))).unwrap(),Owned(v) if v==b"old")
        );
        assert!(matches!(
            reopened
                .with_commands(false, |c| Ok(c.execute(1, b"EXISTS", &[b"set"])))
                .unwrap(),
            Integer(0)
        ));
    }
    #[test]
    fn failed_dispatch_does_not_commit_staged_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.redb");
        let store = Store::open(&path).unwrap();
        let result: io::Result<()> = store.with_commands(true, |c| {
            c.execute(0, b"SET", &[b"x", b"staged"]);
            Err(io::Error::other("dispatch failed"))
        });
        assert!(result.is_err());
        assert!(matches!(
            store
                .with_commands(false, |c| Ok(c.execute(0, b"GET", &[b"x"])))
                .unwrap(),
            Null
        ));
    }
}

#[cfg(test)]
mod persistence_waiter_tests {
    use super::*;
    #[tokio::test]
    async fn storage_failure_wakes_blocked_consumers_with_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("store.redb")).unwrap();
        let worker = RecoveryCoordinator::from(store.clone());
        let wait = tokio::spawn(async move {
            worker
                .brpop(0, &[b"queue", b"0"], &CancellationToken::new())
                .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        store
            .0
            .persistence
            .as_ref()
            .unwrap()
            .fail_commit
            .store(true, Ordering::Relaxed);
        assert!(
            store
                .with_commands(false, |c| Ok(c.execute(0, b"SET", &[b"x", b"value"])))
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(2), wait)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
    }
}

#[cfg(test)]
mod group_commit_tests {
    use super::*;
    fn pause(store: &Store) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (ready, waiting) = std::sync::mpsc::channel();
        let (resume, release) = std::sync::mpsc::channel();
        *store.0.persistence.as_ref().unwrap().pause.lock().unwrap() = Some((ready, release));
        (waiting, resume)
    }
    async fn ready(waiting: std::sync::mpsc::Receiver<()>) {
        tokio::task::spawn_blocking(move || waiting.recv_timeout(Duration::from_secs(10)).unwrap())
            .await
            .unwrap();
    }
    #[tokio::test(flavor = "current_thread")]
    async fn queued_pipeline_retries_on_primary_while_blocking_journal_close_is_paused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        let loading = route.staging().unwrap();
        let primary = route
            .open_primary(dir.path().join("primary"), Store::DEFAULT_CACHE_BYTES)
            .unwrap();
        let push = b"*3\r\n$5\r\nLPUSH\r\n$7\r\nqueue:q\r\n$1\r\nx\r\n";
        let record = [b"\0".as_slice(), push].concat();
        loading
            .with_commands(true, |c| c.append(&[record]))
            .unwrap();
        let (closing, close_started) = std::sync::mpsc::channel();
        let (finish_close, release) = std::sync::mpsc::channel();
        *loading
            .0
            .ingress
            .as_ref()
            .unwrap()
            .pause_close
            .lock()
            .unwrap() = Some((closing, release));
        let (waiting, resume) = pause(primary.primary());
        let recovery = tokio::task::spawn_blocking(move || primary.recover());
        ready(waiting).await;
        assert!(loading.0.execution.try_read().is_err());

        let (mut client, server) = tokio::io::duplex(1024);
        let task = tokio::spawn(crate::server::serve_until_shutdown(
            server,
            Default::default(),
            1,
            route,
            Default::default(),
            CancellationToken::new(),
        ));
        client.write_all(&push.repeat(2)).await.unwrap();
        client.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while loading.0.writer.get().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!task.is_finished());
        resume.send(()).unwrap();
        ready(close_started).await;
        // The single async worker and the writer must both be able to make
        // progress before the blocking recovery thread finishes closing redb.
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!recovery.is_finished());
        finish_close.send(()).unwrap();
        recovery.await.unwrap().unwrap();
        // Keeping a staging clone alive cannot keep the redb file locked.
        drop(
            RecoveryCoordinator::existing(&dir.path().join("journal"))
                .unwrap()
                .unwrap(),
        );
        drop(loading);
        let mut replies = Vec::new();
        client.read_to_end(&mut replies).await.unwrap();
        assert_eq!(replies, b":2\r\n:3\r\n");
    }

    #[tokio::test]
    async fn shutdown_waits_for_disconnected_pop_before_closing_storage() {
        use tokio::io::AsyncWriteExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("disconnect.redb");
        let store = Store::open(&path).unwrap();
        store
            .with_commands(true, |c| Ok(c.execute(0, b"RPUSH", &[b"q", b"a"])))
            .unwrap();
        let (mut client, server) = tokio::io::duplex(1024);
        let task = tokio::spawn(crate::server::serve(
            server,
            Default::default(),
            1,
            store.clone(),
        ));
        let (waiting, resume) = pause(&store);
        client
            .write_all(b"*3\r\n$5\r\nBRPOP\r\n$1\r\nq\r\n$1\r\n0\r\n")
            .await
            .unwrap();
        ready(waiting).await;
        drop(client);
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let drain = async move {
            store.drain_writer().await.unwrap();
            drop(store);
        };
        tokio::pin!(drain);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut drain)
                .await
                .is_err()
        );
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .unwrap();
        let reopened = Store::open(path).unwrap();
        assert!(matches!(
            reopened
                .with_commands(false, |c| Ok(c.execute(0, b"LLEN", &[b"q"])))
                .unwrap(),
            Integer(0)
        ));
    }

    #[tokio::test]
    async fn shutdown_delivers_in_flight_exec_and_pop_after_commit() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("drain.redb")).unwrap();
        let cases: &[(&[u8], &[u8])] = &[
            (b"*1\r\n$5\r\nMULTI\r\n*3\r\n$5\r\nRPUSH\r\n$1\r\nq\r\n$1\r\na\r\n*1\r\n$4\r\nEXEC\r\n",
             b"+OK\r\n+QUEUED\r\n*1\r\n:1\r\n"),
            (b"*3\r\n$5\r\nBRPOP\r\n$1\r\nq\r\n$1\r\n0\r\n*2\r\n$4\r\nINCR\r\n$1\r\nx\r\n",
             b"*2\r\n$1\r\nq\r\n$1\r\na\r\n:1\r\n"),
        ];
        for (wire, expected) in cases {
            let (mut client, server) = tokio::io::duplex(1024);
            let stop = CancellationToken::new();
            let task = tokio::spawn(crate::server::serve_until_shutdown(
                server,
                Default::default(),
                1,
                store.clone(),
                Default::default(),
                stop.clone(),
            ));
            let (waiting, resume) = pause(&store);
            client.write_all(wire).await.unwrap();
            ready(waiting).await;
            stop.cancel();
            tokio::task::yield_now().await;
            resume.send(()).unwrap();
            let mut reply = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut reply))
                .await
                .unwrap()
                .unwrap();
            task.await.unwrap().unwrap();
            assert_eq!(&reply, expected);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn grouped_replies_wait_for_durability_and_recover() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.redb");
        let store = Store::open(&path).unwrap();
        let (waiting, resume) = pause(&store);
        let first = store.clone();
        let first = tokio::spawn(async move {
            first
                .submit(32, |c| Ok(c.execute(0, b"SET", &[b"warm", b"up"])))
                .await
        });
        ready(waiting).await;
        let mut jobs = Vec::new();
        for _ in 0..32 {
            let store = store.clone();
            jobs.push(tokio::spawn(async move {
                store
                    .submit(512, |c| {
                        let mut replies = Vec::new();
                        for _ in 0..16 {
                            c.begin_command();
                            replies.push(c.execute(0, b"INCR", &[b"counter"]));
                        }
                        Ok(replies)
                    })
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while store.0.writer.get().unwrap().queued() != 32 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let (waiting, release) = pause(&store);
        resume.send(()).unwrap();
        first.await.unwrap().unwrap();
        ready(waiting).await;
        assert!(jobs.iter().all(|job| !job.is_finished()));
        assert_eq!(
            store
                .0
                .persistence
                .as_ref()
                .unwrap()
                .commits
                .load(Ordering::Relaxed),
            1
        );
        release.send(()).unwrap();
        let mut numbers = Vec::new();
        for job in jobs {
            for reply in job.await.unwrap().unwrap() {
                if let Integer(n) = reply {
                    numbers.push(n);
                } else {
                    panic!("expected integer");
                }
            }
        }
        numbers.sort();
        assert_eq!(numbers, (1..=512).collect::<Vec<_>>());
        assert_eq!(
            store
                .0
                .persistence
                .as_ref()
                .unwrap()
                .commits
                .load(Ordering::Relaxed),
            2
        );
        drop(store);
        let store = Store::open(&path).unwrap();
        assert!(
            matches!(store.with_commands(false, |c| Ok(c.execute(0, b"GET", &[b"counter"]))).unwrap(), Owned(v) if v == b"512")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wire_pipeline_is_one_commit_and_withholds_read_replies() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("wire.redb")).unwrap();
        let (mut client, server) = tokio::io::duplex(65536);
        let server = tokio::spawn(crate::server::serve(
            server,
            Default::default(),
            1,
            store.clone(),
        ));
        let (waiting, resume) = pause(&store);
        let mut wire = b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n".to_vec();
        for _ in 0..16 {
            wire.extend_from_slice(b"*2\r\n$4\r\nINCR\r\n$1\r\nx\r\n");
        }
        wire.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$1\r\nx\r\n");
        client.write_all(&wire).await.unwrap();
        ready(waiting).await;
        let mut byte = [0];
        assert!(
            tokio::time::timeout(Duration::from_millis(20), client.read(&mut byte))
                .await
                .is_err()
        );
        resume.send(()).unwrap();
        let expected = format!(
            "+OK\r\n{}$2\r\n16\r\n",
            (1..=16).map(|n| format!(":{n}\r\n")).collect::<String>()
        );
        let mut output = vec![0; expected.len()];
        client.read_exact(&mut output).await.unwrap();
        assert_eq!(output, expected.as_bytes());
        assert_eq!(
            store
                .0
                .persistence
                .as_ref()
                .unwrap()
                .commits
                .load(Ordering::Relaxed),
            1
        );
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversized_envelope_applies_backpressure_without_splitting() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("budget.redb")).unwrap();
        let (waiting, resume) = pause(&store);
        let first = store.clone();
        let first = tokio::spawn(async move {
            first
                .submit(crate::writer::BUDGET + 1, |c| {
                    Ok(c.execute(0, b"SET", &[b"large", b"yes"]))
                })
                .await
        });
        ready(waiting).await;
        let second = store.clone();
        let mut second = tokio::spawn(async move {
            second
                .submit(32, |c| Ok(c.execute(0, b"GET", &[b"large"])))
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut second)
                .await
                .is_err()
        );
        assert_eq!(store.0.writer.get().unwrap().queued(), 0);
        resume.send(()).unwrap();
        first.await.unwrap().unwrap();
        assert!(matches!(second.await.unwrap().unwrap(), Owned(v) if v == b"yes"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn group_failure_withholds_all_success_and_rolls_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("failed.redb");
        let store = Store::open(&path).unwrap();
        let (waiting, resume) = pause(&store);
        let first = store.clone();
        let first = tokio::spawn(async move {
            first
                .submit(32, |c| Ok(c.execute(0, b"SET", &[b"warm", b"up"])))
                .await
        });
        ready(waiting).await;
        let mut jobs = Vec::new();
        for _ in 0..8 {
            let store = store.clone();
            jobs.push(tokio::spawn(async move {
                store
                    .submit(128, |c| {
                        for _ in 0..16 {
                            c.execute(0, b"INCR", &[b"counter"]);
                        }
                        Ok(())
                    })
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while store.0.writer.get().unwrap().queued() != 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        store
            .0
            .persistence
            .as_ref()
            .unwrap()
            .fail_commit
            .store(true, Ordering::Relaxed);
        resume.send(()).unwrap();
        first.await.unwrap().unwrap();
        for job in jobs {
            assert!(job.await.unwrap().is_err());
        }
        assert_eq!(
            store
                .0
                .persistence
                .as_ref()
                .unwrap()
                .commits
                .load(Ordering::Relaxed),
            1
        );
        assert!(
            store
                .submit(10, |c| Ok(c.execute(0, b"GET", &[b"counter"])))
                .await
                .is_err()
        );
        drop(store);
        let store = Store::open(&path).unwrap();
        assert!(matches!(
            store
                .with_commands(false, |c| Ok(c.execute(0, b"GET", &[b"counter"])))
                .unwrap(),
            Null
        ));
        assert!(
            matches!(store.with_commands(false, |c| Ok(c.execute(0, b"GET", &[b"warm"]))).unwrap(), Owned(v) if v == b"up")
        );
    }
}

#[cfg(test)]
mod direct_list_tests {
    use super::*;
    fn run(store: &Store, cmd: &[u8], args: &[&[u8]]) -> Vec<u8> {
        store
            .with_commands(true, |c| {
                let mut out = vec![];
                c.execute(0, cmd, args)
                    .encode(crate::resp::Protocol::V2, &mut out)?;
                Ok(out)
            })
            .unwrap()
    }
    fn seed(store: &Store) {
        run(store, b"RPUSH", &[b"q", b"a", b"b", b"a"]);
        run(store, b"PEXPIRE", &[b"q", b"600000"]);
    }
    #[test]
    fn snapshot_keeps_one_view_across_batch_commits_and_list_elements() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("live.redb")).unwrap();
        let path = dir.path().join("snapshot.redb");
        seed(&store);
        // This key sorts after q and forces a destination commit after list metadata.
        let padding = vec![0; 8 * 1024 * 1024];
        assert_eq!(run(&store, b"SET", &[b"padding", &padding]), b"+OK\r\n");
        let mut batches = 0;
        let status = store
            .0
            .persistence
            .as_ref()
            .unwrap()
            .snapshot(&path, None, || {
                batches += 1;
                if batches == 1 {
                    assert_eq!(run(&store, b"LPOP", &[b"q"]), b"$1\r\na\r\n");
                }
            })
            .unwrap();
        assert!(matches!(status, SnapshotStatus::Synced));
        assert!(batches > 0);
        assert_eq!(run(&store, b"LLEN", &[b"q"]), b":2\r\n");
        let restored = Store::open(path).unwrap();
        assert_eq!(
            run(&restored, b"LRANGE", &[b"q", b"0", b"-1"]),
            b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\na\r\n"
        );
    }

    #[test]
    fn direct_endpoint_and_ttl_before_images_contain_only_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("large.redb")).unwrap();
        store
            .with_commands(true, |c| {
                for _ in 0..10000 {
                    c.execute(0, b"RPUSH", &[b"q", b"value"]);
                }
                Ok(())
            })
            .unwrap();
        store
            .with_commands(true, |c| {
                c.execute(0, b"LPUSH", &[b"q", b"new"]);
                c.execute(0, b"RPOP", &[b"q"]);
                c.execute(0, b"PEXPIRE", &[b"q", b"600000"]);
                let journal = c.journal.borrow();
                let BeforeImage::Full(Some(before)) = journal.get(&(0, b"q".to_vec())).unwrap()
                else {
                    panic!("expected metadata before-image")
                };
                assert!(matches!(&before.value, Value::DiskList(list) if list.len == 10000));
                assert_eq!(journal.len(), 1);
                Ok(())
            })
            .unwrap();
        assert_eq!(run(&store, b"LLEN", &[b"q"]), b":10000\r\n");
        let map = store.0.databases[0].keys.lock().unwrap();
        assert!(matches!(&map[b"q".as_slice()].value, Value::DiskList(list) if list.len == 10000));
    }
    #[test]
    fn failed_direct_list_groups_restore_payloads_positions_and_ttl() {
        type Request<'a> = (&'a [u8], &'a [&'a [u8]]);
        let batches: &[&[Request<'_>]] = &[
            &[(b"LPUSH", &[b"q", b"new"]), (b"RPOP", &[b"q"])],
            &[
                (b"LPOP", &[b"q"]),
                (b"LREM", &[b"q", b"-1", b"a"]),
                (b"RPOP", &[b"q"]),
                (b"RPUSH", &[b"q", b"recreated"]),
            ],
            &[(b"LPUSH", &[b"q", b"new"]), (b"SET", &[b"q", b"replaced"])],
            &[(b"RPOP", &[b"q"]), (b"DEL", &[b"q"])],
            &[(b"LPOP", &[b"q"]), (b"PEXPIRE", &[b"q", b"0"])],
            &[(b"LPOP", &[b"q"]), (b"FLUSHDB", &[])],
            &[(b"LPOP", &[b"q"]), (b"PERSIST", &[b"q"])],
        ];
        for fail_disk in [false, true] {
            for batch in batches {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("rollback.redb");
                let store = Store::open(&path).unwrap();
                seed(&store);
                let expires = store.0.databases[0].keys.lock().unwrap()[b"q".as_slice()].expires;
                if fail_disk {
                    store
                        .0
                        .persistence
                        .as_ref()
                        .unwrap()
                        .fail_commit
                        .store(true, Ordering::Relaxed);
                }
                let result: io::Result<()> = store.with_commands(true, |c| {
                    for (cmd, args) in *batch {
                        c.execute(0, cmd, args);
                    }
                    if fail_disk {
                        Ok(())
                    } else {
                        Err(io::Error::other("abort prepared group"))
                    }
                });
                assert!(result.is_err());
                {
                    let map = store.0.databases[0].keys.lock().unwrap();
                    let entry = &map[b"q".as_slice()];
                    assert_eq!(entry.expires, expires);
                    assert!(
                        matches!(&entry.value, Value::DiskList(list) if list.len == 3 && list.bytes == 3 && list.left == 0 && list.right == 2)
                    );
                }
                drop(store);
                let store = Store::open(&path).unwrap();
                assert_eq!(
                    run(&store, b"LRANGE", &[b"q", b"0", b"-1"]),
                    b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\na\r\n"
                );
                assert_eq!(
                    store.0.databases[0].keys.lock().unwrap()[b"q".as_slice()].expires,
                    expires
                );
            }
        }
    }
    #[test]
    fn expiry_during_a_group_removes_disk_records_before_recreation() {
        for cmd in [b"LPOP".as_slice(), b"INFO", b"SCAN"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("expiry.redb");
            let store = Store::open(&path).unwrap();
            seed(&store);
            store
                .with_commands(true, |c| {
                    c.execute(0, b"RPOP", &[b"q"]);
                    c.now.set(SystemTime::now() + Duration::from_secs(601));
                    let args: &[&[u8]] = match cmd {
                        b"INFO" => &[],
                        b"SCAN" => &[b"0"],
                        _ => &[b"q"],
                    };
                    c.execute(0, cmd, args);
                    c.execute(0, b"RPUSH", &[b"q", b"fresh"]);
                    Ok(())
                })
                .unwrap();
            drop(store);
            let store = Store::open(&path).unwrap();
            assert_eq!(
                run(&store, b"LRANGE", &[b"q", b"0", b"-1"]),
                b"*1\r\n$5\r\nfresh\r\n"
            );
            assert_eq!(run(&store, b"PTTL", &[b"q"]), b":-1\r\n");
        }
    }

    #[test]
    fn draining_recreating_and_reusing_positions_matches_memory_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reuse.redb");
        let mut disk = Store::open(&path).unwrap();
        let memory = Store::default();
        seed(&disk);
        seed(&memory);
        // Deterministic binary-safe mixed commands, including whole-key promotion.
        let mut random = 1234567u64;
        for group in 0..120 {
            let mut requests = Vec::new();
            for _ in 0..20 {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                let command: (&[u8], Vec<&[u8]>) = match (random >> 32) % 12 {
                    0 => (b"LPUSH", vec![b"q", b"\0x", b"a"]),
                    1 => (b"RPUSH", vec![b"q", b"a", b"\xff"]),
                    2 => (b"LPOP", vec![b"q"]),
                    3 => (b"RPOP", vec![b"q"]),
                    4 => (b"LREM", vec![b"q", b"-1", b"a"]),
                    5 => (b"DEL", vec![b"q"]),
                    6 => (b"SET", vec![b"q", b"string"]),
                    7 => (b"PERSIST", vec![b"q"]),
                    8 => (b"PEXPIRE", vec![b"q", b"600000"]),
                    9 => (b"PEXPIRE", vec![b"q", b"0"]),
                    10 => (b"BRPOP", vec![b"absent", b"q", b"0"]),
                    _ => (b"LRANGE", vec![b"q", b"0", b"-1"]),
                };
                requests.push(command);
            }
            let execute = |c: &Commands<'_>| -> io::Result<Vec<u8>> {
                let mut replies = Vec::new();
                for (cmd, args) in &requests {
                    c.execute(0, cmd, args)
                        .encode(crate::resp::Protocol::V3, &mut replies)?;
                }
                Ok(replies)
            };
            assert_eq!(
                disk.with_commands(true, execute).unwrap(),
                memory.with_commands(true, execute).unwrap()
            );
            if group % 10 == 0 {
                drop(disk);
                disk = Store::open(&path).unwrap();
                assert_eq!(run(&disk, b"TYPE", &[b"q"]), run(&memory, b"TYPE", &[b"q"]));
                assert_eq!(
                    run(&disk, b"LRANGE", &[b"q", b"0", b"-1"]),
                    run(&memory, b"LRANGE", &[b"q", b"0", b"-1"])
                );
            }
        }
    }
}

#[cfg(test)]
mod direct_storage_error_tests {
    use super::*;
    #[test]
    fn element_access_failure_aborts_mixed_writes_and_restores_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("access-failure.redb");
        let store = Store::open(&path).unwrap();
        store
            .with_commands(true, |c| {
                c.execute(0, b"RPUSH", &[b"q", b"original"]);
                Ok(())
            })
            .unwrap();
        let result = store.with_commands(true, |c| {
            c.execute(1, b"SET", &[b"unacknowledged", b"value"]);
            // Inject a storage invariant failure within the uncommitted group.
            c.with_disk(|tx| crate::disk_list::delete(tx, 0, b"q"))?;
            assert!(c.execute(0, b"LPOP", &[b"q"]).is_error());
            // Even a later apparent success must never escape the failed group.
            c.execute(0, b"RPUSH", &[b"new", b"job"]);
            Ok(())
        });
        assert!(result.is_err());
        assert!(store.with_commands(false, |_| Ok(())).is_err());
        drop(store);
        let store = Store::open(&path).unwrap();
        store
            .with_commands(false, |c| {
                assert!(matches!(c.execute(0, b"LPOP", &[b"q"]), Owned(v) if v == b"original"));
                assert!(matches!(c.execute(0, b"EXISTS", &[b"new"]), Integer(0)));
                assert!(matches!(
                    c.execute(1, b"EXISTS", &[b"unacknowledged"]),
                    Integer(0)
                ));
                Ok(())
            })
            .unwrap();
    }
}

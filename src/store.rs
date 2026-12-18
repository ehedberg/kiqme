use crate::resp::Reply::{self, *};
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

pub(crate) type Data = Vec<u8>;
#[derive(Clone)]
pub(crate) enum Value {
    String(Data),
    Hash(crate::hash::Hash),
    List(crate::list::List),
    Set(crate::set::Set),
    SortedSet(crate::sorted_set::SortedSet),
}
impl Value {
    fn kind(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Hash(_) => "hash",
            Self::List(_) => "list",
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
fn number(b: &[u8]) -> Option<i64> {
    let n = std::str::from_utf8(b).ok()?.parse::<i64>().ok()?;
    (n.to_string().as_bytes() == b).then_some(n)
}
fn deadline(now: SystemTime, n: i64, ms: bool) -> Option<SystemTime> {
    let n = n.try_into().ok()?;
    now.checked_add(if ms {
        Duration::from_millis(n)
    } else {
        Duration::from_secs(n)
    })
}
fn index(i: i64, len: usize) -> i64 {
    if i < 0 { len as i64 + i } else { i }
}
// Only constructed while the store's execution gate is held. This lets EXEC
// reuse ordinary dispatch without reacquiring the gate for each queued command.
pub(crate) struct Commands<'a> {
    store: &'a Store,
    now: Cell<SystemTime>,
    journal: RefCell<BTreeMap<(usize, Data), Before>>,
}
// List journals outlive removal of the working key, so draining and recreating
// a queue in one group preserves its original records and metadata.
enum Before {
    Full(Option<Entry>),
    List {
        expires: Option<SystemTime>,
        delta: Arc<Mutex<crate::list::Delta>>,
    },
}
impl Before {
    fn restore(&self, current: Option<Entry>) -> Option<Entry> {
        match self {
            Self::Full(before) => before.clone(),
            Self::List { expires, delta } => {
                let list = match current {
                    Some(Entry {
                        value: Value::List(list),
                        ..
                    }) => list,
                    _ => Default::default(),
                };
                Some(Entry {
                    value: Value::List(delta.lock().unwrap().restore(list)),
                    expires: *expires,
                })
            }
        }
    }
}
impl Commands<'_> {
    pub(crate) fn begin_command(&self) {
        // Memory dispatch already constructs one context per request. Only the
        // persistent writer reuses a context across multiple requests.
        if self.store.is_persistent() {
            self.now.set(SystemTime::now());
        }
    }

    fn capture(&self, db: usize, cmd: &[u8], a: &[&[u8]]) {
        if !self.store.is_persistent() || cmd == b"SCRIPT" {
            return;
        }
        let read_only = matches!(
            cmd,
            b"INFO"
                | b"SCAN"
                | b"TYPE"
                | b"TTL"
                | b"PTTL"
                | b"GET"
                | b"MGET"
                | b"EXISTS"
                | b"LLEN"
                | b"LINDEX"
                | b"LRANGE"
                | b"SMEMBERS"
                | b"SCARD"
                | b"SISMEMBER"
                | b"ZCARD"
                | b"ZRANGE"
                | b"SSCAN"
                | b"HSCAN"
                | b"ZSCAN"
                | b"HGET"
                | b"HMGET"
                | b"HGETALL"
                | b"HLEN"
                | b"HEXISTS"
                | b"HKEYS"
                | b"HVALS"
                | b"BITFIELD_RO"
        );
        let dbs: Vec<_> = if cmd == b"INFO" {
            (0..16).collect()
        } else {
            vec![db]
        };
        for db in dbs {
            let mut map = self.store.0.databases[db].keys.lock().unwrap();
            let keys: Vec<&[u8]> = match cmd {
                b"INFO" | b"SCAN" | b"FLUSHDB" => map.keys().map(Vec::as_slice).collect(),
                b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => a.to_vec(),
                b"MSET" => a.iter().step_by(2).copied().collect(),
                b"EVALSHA" => a.get(2).copied().into_iter().collect(),
                b"BRPOP" => a
                    .get(..a.len().saturating_sub(1))
                    .unwrap_or_default()
                    .to_vec(),
                _ => a.first().copied().into_iter().collect(),
            };
            let keys: Vec<_> = keys.into_iter().map(<[u8]>::to_vec).collect();
            let mut journal = self.journal.borrow_mut();
            for key in keys {
                let journal_key = (db, key);
                let key = journal_key.1.as_slice();
                if read_only && map.get(key).is_none_or(|entry| entry.live(self.now.get())) {
                    continue;
                }
                let metadata_only = cmd == b"PERSIST"
                    || matches!(cmd, b"EXPIRE" | b"PEXPIRE")
                        && a.get(1).and_then(|v| number(v)).is_none_or(|n| n > 0);
                let incremental = metadata_only
                    || matches!(
                        cmd,
                        b"LPUSH" | b"RPUSH" | b"LPOP" | b"RPOP" | b"BRPOP" | b"LREM"
                    );
                if let Some(before) = journal.get_mut(&journal_key) {
                    if let Before::List { delta, .. } = before {
                        if !incremental
                            || map
                                .get(key)
                                .is_some_and(|entry| !entry.live(self.now.get()))
                        {
                            // Whole-key operations need the original full value. Pay
                            // that cost only here, folding earlier element edits back.
                            let original = before.restore(map.get(key).cloned());
                            if let Some(Entry {
                                value: Value::List(list),
                                ..
                            }) = map.get_mut(key)
                            {
                                list.1 = None;
                            }
                            *before = Before::Full(original);
                        } else if matches!(cmd, b"LPUSH" | b"RPUSH")
                            && a.len() >= 2
                            && !map.contains_key(key)
                        {
                            // Last pop removed the key; keep the same record journal
                            // when a later push reuses its positions.
                            let list = crate::list::List(Default::default(), Some(delta.clone()));
                            map.insert(key.to_vec(), Entry::new(Value::List(list)));
                        }
                    }
                    continue;
                }
                let before = if incremental
                    && let Some(entry) = map.get_mut(key)
                    && entry.live(self.now.get())
                    && let Value::List(list) = &mut entry.value
                {
                    let delta = Arc::new(Mutex::new(crate::list::Delta::default()));
                    list.1 = Some(delta.clone());
                    Before::List {
                        expires: entry.expires,
                        delta,
                    }
                } else {
                    Before::Full(map.get(key).cloned())
                };
                journal.insert(journal_key, before);
            }
        }
    }
    fn rollback(&self) {
        for ((db, key), before) in self.journal.borrow().iter() {
            let mut map = self.store.0.databases[*db].keys.lock().unwrap();
            let original = before.restore(map.remove(key));
            if let Some(original) = original {
                map.insert(key.clone(), original);
            }
        }
    }
    fn commit(&self) -> io::Result<()> {
        let Some(disk) = &self.store.0.persistence else {
            return Ok(());
        };
        let mut changes = vec![];
        for ((db, key), before) in self.journal.borrow().iter() {
            let map = self.store.0.databases[*db].keys.lock().unwrap();
            match before {
                Before::Full(before) => {
                    crate::persistence::diff(*db, key, before.as_ref(), map.get(key), &mut changes)?
                }
                Before::List { expires, delta } => {
                    if map
                        .get(key)
                        .is_some_and(|entry| !matches!(entry.value, Value::List(_)))
                    {
                        return Err(io::Error::other("list journal contains a replaced key"));
                    }
                    crate::persistence::list_changes(
                        *db,
                        key,
                        *expires,
                        map.get(key).map(|entry| entry.expires),
                        &delta.lock().unwrap(),
                        &mut changes,
                    )?;
                }
            }
        }
        disk.commit(&changes)?;
        for ((db, key), before) in self.journal.borrow().iter() {
            if matches!(before, Before::List { .. })
                && let Some(Entry {
                    value: Value::List(list),
                    ..
                }) = self.store.0.databases[*db]
                    .keys
                    .lock()
                    .unwrap()
                    .get_mut(key)
            {
                list.1 = None;
            }
        }
        Ok(())
    }

    pub(crate) fn execute(&self, db: usize, cmd: &[u8], a: &[&[u8]]) -> Reply<'static> {
        self.capture(db, cmd, a);
        self.store.execute(db, cmd, a, self.now.get())
    }
}
impl Store {
    pub(crate) fn connection(&self) -> crate::info::Connection {
        self.0.info.connect()
    }

    fn info(&self, sections: &[&[u8]], now: SystemTime) -> Reply<'static> {
        let mut payload = 0;
        let mut keyspace = String::new();
        for (i, db) in self.0.databases.iter().enumerate() {
            let mut keys = db.keys.lock().unwrap();
            keys.retain(|_, e| e.live(now));
            let mut expires = 0;
            let mut ttl = 0u128;
            for (key, entry) in keys.iter() {
                payload += key.len()
                    + match &entry.value {
                        Value::String(v) => v.len(),
                        Value::List(v) => v.iter().map(Vec::len).sum(),
                        Value::Set(v) => v.iter().map(Vec::len).sum(),
                        Value::Hash(v) => v.payload_bytes(),
                        Value::SortedSet(v) => v.payload_bytes(),
                    };
                if let Some(end) = entry.expires {
                    expires += 1;
                    ttl += end.duration_since(now).unwrap_or_default().as_millis();
                }
            }
            if !keys.is_empty() {
                keyspace.push_str(&format!(
                    "db{i}:keys={},expires={expires},avg_ttl={}\r\n",
                    keys.len(),
                    ttl.checked_div(expires).unwrap_or(0)
                ));
            }
        }
        self.0
            .info
            .reply(sections, payload, &keyspace, self.is_persistent())
    }

    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let (persistence, databases) = crate::persistence::Persistence::open(path.as_ref())?;
        let shared = Shared {
            persistence: Some(persistence),
            ..Default::default()
        };
        for (db, keys) in shared.databases.iter().zip(databases) {
            *db.keys.lock().unwrap() = keys;
        }
        let store = Self(Arc::new(shared));
        store.purge()?;
        Ok(store)
    }
    pub fn is_persistent(&self) -> bool {
        self.0.persistence.is_some()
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
            if self.0.failed.load(Ordering::Relaxed) {
                return Err(io::Error::other(
                    "persistent store unavailable; restart required",
                ));
            }
            let commands = Commands {
                store: self,
                now: Cell::new(SystemTime::now()),
                journal: RefCell::new(BTreeMap::new()),
            };
            match f(&commands) {
                Ok(value) => match commands.commit() {
                    Ok(()) => Ok(value),
                    Err(error) => {
                        self.0.failed.store(true, Ordering::Relaxed);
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
        if transaction || self.is_persistent() {
            let _gate = self.0.execution.write().unwrap();
            run()
        } else {
            let _gate = self.0.execution.read().unwrap();
            run()
        }
    }

    pub fn purge(&self) -> io::Result<()> {
        self.with_commands(false, |commands| {
            commands.capture(0, b"INFO", &[]);
            for db in self.0.databases.iter() {
                db.keys
                    .lock()
                    .unwrap()
                    .retain(|_, entry| entry.live(commands.now.get()));
            }
            Ok(())
        })
    }

    // Subscribe before checking the queues so a concurrent push cannot be lost.
    pub(crate) async fn brpop(&self, db: usize, args: &[&[u8]]) -> io::Result<Reply<'static>> {
        if args.len() < 2 {
            return Ok(SYNTAX);
        }
        let Some(delay) = std::str::from_utf8(args.last().unwrap())
            .ok()
            .and_then(|s| s.parse().ok())
            .and_then(|n| Duration::try_from_secs_f64(n).ok())
        else {
            return Ok(Error("ERR invalid timeout"));
        };
        let Some(end) = tokio::time::Instant::now().checked_add(delay) else {
            return Ok(NUMBER);
        };
        loop {
            let changed = self.0.databases[db].changed.notified();
            let reply = if self.is_persistent() {
                let args: Vec<_> = args.iter().map(|a| a.to_vec()).collect();
                self.submit(args.iter().map(Vec::len).sum(), move |commands| {
                    let a: Vec<_> = args.iter().map(Vec::as_slice).collect();
                    commands.begin_command();
                    Ok(commands.execute(db, b"BRPOP", &a))
                })
                .await?
            } else {
                self.with_commands(false, |commands| Ok(commands.execute(db, b"BRPOP", args)))?
            };
            if !matches!(reply, NullArray) {
                return Ok(reply);
            }
            if delay.is_zero() {
                changed.await;
            } else if tokio::time::timeout_at(end, changed).await.is_err() {
                return Ok(NullArray);
            }
        }
    }

    fn execute(&self, db: usize, cmd: &[u8], a: &[&[u8]], now: SystemTime) -> Reply<'static> {
        if cmd == b"INFO" {
            return self.info(a, now);
        }
        if cmd == b"SCRIPT" {
            return self.0.scripts.execute(a);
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
            if !self.0.scripts.contains(a[0]) {
                return crate::scripts::NOSCRIPT;
            }
            if keys != 1 || a.len() != 4 {
                return Error(
                    "ERR Sidekiq scheduler script requires one key and one score argument",
                );
            }
            let db = &self.0.databases[db];
            let mut map = db.keys.lock().unwrap();
            // Reuse the command behavior, including expiry, bounds and errors,
            // while holding one lock across both operations. Never await here.
            return match Self::locked(
                db,
                &mut map,
                now,
                b"ZRANGE",
                &[a[2], b"-inf", a[3], b"BYSCORE", b"LIMIT", b"0", b"1"],
            ) {
                Array(mut rows) => match rows.pop() {
                    Some(Owned(member)) => {
                        Self::locked(db, &mut map, now, b"ZREM", &[a[2], &member]);
                        Owned(member)
                    }
                    None => Null,
                    _ => unreachable!("ZRANGE returns bulk members"),
                },
                error => error,
            };
        }
        let db = &self.0.databases[db];
        let mut map = db.keys.lock().unwrap();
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
                    Error(e) => return Error(e),
                    job => return Array(vec![Owned(key.to_vec()), job]),
                }
            }
            return NullArray;
        }
        Self::locked(db, &mut map, now, cmd, a)
    }

    fn locked(
        db: &Database,
        map: &mut HashMap<Data, Entry>,
        now: SystemTime,
        cmd: &[u8],
        a: &[&[u8]],
    ) -> Reply<'static> {
        if cmd == b"FLUSHDB" && a.is_empty() {
            map.clear();
            return OK;
        }
        let bitfield = if matches!(cmd, b"BITFIELD" | b"BITFIELD_RO") {
            if a.is_empty() {
                return Error(if cmd == b"BITFIELD" {
                    "ERR wrong number of arguments for 'bitfield' command"
                } else {
                    "ERR wrong number of arguments for 'bitfield_ro' command"
                });
            }
            match crate::bitfield::Bitfield::parse(&a[1..], cmd == b"BITFIELD_RO") {
                Ok(ops) => Some(ops),
                Err(error) => return error,
            }
        } else {
            None
        };
        let hash = crate::hash::arity(cmd, a.len() + 1);
        if let Some(error) = crate::hash::input_error(cmd, a) {
            return error;
        }
        let arity_error = match cmd {
            b"ZINCRBY" if a.len() != 3 => {
                Some("ERR wrong number of arguments for 'zincrby' command")
            }
            b"ZADD" if a.len() < 3 => Some("ERR wrong number of arguments for 'zadd' command"),
            b"ZCARD" if a.len() != 1 => Some("ERR wrong number of arguments for 'zcard' command"),
            b"ZRANGE" if a.len() < 3 => Some("ERR wrong number of arguments for 'zrange' command"),
            b"ZREM" if a.len() < 2 => Some("ERR wrong number of arguments for 'zrem' command"),
            b"ZPOPMIN" if a.is_empty() || a.len() > 2 => {
                Some("ERR wrong number of arguments for 'zpopmin' command")
            }
            b"ZREMRANGEBYRANK" if a.len() != 3 => {
                Some("ERR wrong number of arguments for 'zremrangebyrank' command")
            }
            b"ZREMRANGEBYSCORE" if a.len() != 3 => {
                Some("ERR wrong number of arguments for 'zremrangebyscore' command")
            }
            _ => None,
        };
        if let Some(error) = arity_error {
            return Error(error);
        }
        if cmd == b"ZINCRBY" && crate::sorted_set::score(a[1]).is_none() {
            return Error("ERR value is not a valid float");
        }
        if cmd == b"SCAN" {
            let Some(raw_cursor) = a.first() else {
                return Error("ERR wrong number of arguments for 'scan' command");
            };
            let scan = match crate::scan::cursor(raw_cursor)
                .and_then(|c| crate::scan::Scan::parse_options(c, &a[1..], true))
            {
                Ok(scan) => scan,
                Err(error) => return error,
            };
            map.retain(|_, e| e.live(now));
            return scan.page(map.iter().map(|(k, e)| (k.as_slice(), e)), |key, entry| {
                if scan
                    .key_type
                    .is_none_or(|t| t.eq_ignore_ascii_case(entry.value.kind().as_bytes()))
                {
                    vec![Owned(key.to_vec())]
                } else {
                    vec![]
                }
            });
        }
        let scan = if matches!(cmd, b"SSCAN" | b"HSCAN" | b"ZSCAN") {
            if a.len() < 2 {
                return match cmd {
                    b"SSCAN" => Error("ERR wrong number of arguments for 'sscan' command"),
                    b"HSCAN" => Error("ERR wrong number of arguments for 'hscan' command"),
                    _ => Error("ERR wrong number of arguments for 'zscan' command"),
                };
            }
            match crate::scan::cursor(a[1]) {
                Ok(cursor) => Some(cursor),
                Err(error) => return error,
            }
        } else {
            None
        };
        let Some(&k) = a.first() else {
            return SYNTAX;
        };
        let mut expire = |key: &[u8]| {
            if map.get(key).is_some_and(|e| !e.live(now)) {
                map.remove(key);
            }
        };
        if matches!(cmd, b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET") {
            for key in a {
                expire(key);
            }
        } else {
            expire(k);
        }
        if let Some(bitfield) = bitfield {
            let mut empty = Entry::new(Value::String(vec![]));
            let entry = map.get_mut(k).unwrap_or(&mut empty);
            let Value::String(data) = &mut entry.value else {
                return WRONG;
            };
            let reply = bitfield.execute(data);
            if bitfield.writes() && !matches!(reply, Error(_)) && !map.contains_key(k) {
                map.insert(k.to_vec(), empty);
            }
            return reply;
        }
        if let Some(cursor) = scan {
            let Some(entry) = map.get(k) else {
                return crate::scan::Scan::empty_reply();
            };
            if !matches!(
                (cmd, &entry.value),
                (b"SSCAN", Value::Set(_))
                    | (b"HSCAN", Value::Hash(_))
                    | (b"ZSCAN", Value::SortedSet(_))
            ) {
                return WRONG;
            }
            let scan = match crate::scan::Scan::parse(cursor, &a[2..]) {
                Ok(scan) => scan,
                Err(error) => return error,
            };
            return match &entry.value {
                Value::Set(set) => set.scan(&scan),
                Value::Hash(hash) => hash.scan(&scan),
                Value::SortedSet(set) => set.scan(&scan),
                _ => unreachable!(),
            };
        }
        if hash == Some(true) {
            let mut empty = Entry::new(Value::Hash(Default::default()));
            let entry = map.get_mut(k).unwrap_or(&mut empty);
            let Value::Hash(fields) = &mut entry.value else {
                return WRONG;
            };
            let reply = fields.execute(cmd, &a[1..]);
            if fields.is_empty() {
                map.remove(k);
            } else if !map.contains_key(k) {
                map.insert(k.to_vec(), empty);
            }
            return reply;
        }
        if matches!(
            cmd,
            b"ZADD"
                | b"ZINCRBY"
                | b"ZCARD"
                | b"ZRANGE"
                | b"ZREM"
                | b"ZPOPMIN"
                | b"ZREMRANGEBYRANK"
                | b"ZREMRANGEBYSCORE"
        ) {
            let mut empty = Entry::new(Value::SortedSet(Default::default()));
            let entry = map.get_mut(k).unwrap_or(&mut empty);
            let Value::SortedSet(set) = &mut entry.value else {
                return WRONG;
            };
            let reply = set.execute(cmd, &a[1..]);
            if set.is_empty() {
                map.remove(k);
            } else if !map.contains_key(k) {
                map.insert(k.to_vec(), empty);
            }
            return reply;
        }
        if matches!(cmd, b"EXPIRE" | b"PEXPIRE") && a.len() > 3 {
            if a[2..].iter().any(|o| o.eq_ignore_ascii_case(b"NX"))
                && a[2..].iter().any(|o| {
                    o.eq_ignore_ascii_case(b"XX")
                        || o.eq_ignore_ascii_case(b"GT")
                        || o.eq_ignore_ascii_case(b"LT")
                })
            {
                return Error(
                    "ERR NX and XX, GT or LT options at the same time are not compatible",
                );
            }
            return SYNTAX;
        }
        match (cmd, a.len()) {
            (b"DEL" | b"UNLINK", _) => {
                Integer(a.iter().filter(|&&key| map.remove(key).is_some()).count() as i64)
            }
            (b"EXISTS", _) => {
                Integer(a.iter().filter(|&&key| map.contains_key(key)).count() as i64)
            }
            (b"TYPE", 1) => Simple(map.get(k).map_or("none", |e| e.value.kind())),
            (b"TTL" | b"PTTL", 1) => match map.get(k) {
                None => Integer(-2),
                Some(e) => Integer(e.expires.map_or(-1, |t| {
                    let ms = t.duration_since(now).unwrap_or_default().as_millis();
                    let n = if cmd == b"TTL" { (ms + 500) / 1000 } else { ms };
                    n.min(i64::MAX as u128) as i64
                })),
            },
            (b"PERSIST", 1) => {
                Integer(map.get_mut(k).and_then(|e| e.expires.take()).is_some() as i64)
            }
            (b"EXPIRE" | b"PEXPIRE", 2 | 3) => {
                let Some(n) = number(a[1]) else {
                    return NUMBER;
                };
                let option = a.get(2).map(|s| s.to_ascii_uppercase());
                let Some(e) = map.get_mut(k) else {
                    return Integer(0);
                };
                match option.as_deref() {
                    Some(b"NX") if e.expires.is_some() => return Integer(0),
                    Some(b"XX") if e.expires.is_none() => return Integer(0),
                    None | Some(b"NX" | b"XX") => (),
                    _ => return SYNTAX,
                }
                if n <= 0 {
                    map.remove(k);
                } else {
                    let Some(t) = deadline(now, n, cmd == b"PEXPIRE") else {
                        return NUMBER;
                    };
                    e.expires = Some(t);
                }
                Integer(1)
            }
            (b"SET", 2..) => {
                let mut opts = a[2..].iter();
                let mut condition = None;
                let mut expires = None;
                while let Some(o) = opts.next() {
                    match o.to_ascii_uppercase().as_slice() {
                        b"NX" | b"XX" if condition.is_none() => {
                            condition = Some(o.eq_ignore_ascii_case(b"XX"))
                        }
                        b"EX" | b"PX" if expires.is_none() => {
                            let Some(t) = opts
                                .next()
                                .and_then(|v| number(v))
                                .filter(|&n| n > 0)
                                .and_then(|n| deadline(now, n, o.eq_ignore_ascii_case(b"PX")))
                            else {
                                return Error("ERR invalid expire time in set");
                            };
                            expires = Some(t);
                        }
                        _ => return SYNTAX,
                    }
                }
                if condition.is_some_and(|exists| exists != map.contains_key(k)) {
                    return Null;
                }
                map.insert(
                    k.to_vec(),
                    Entry {
                        value: Value::String(a[1].to_vec()),
                        expires,
                    },
                );
                OK
            }
            (b"MSET", n) if n % 2 != 0 => Error("ERR wrong number of arguments for 'mset' command"),
            (b"MSET", _) => {
                for pair in a.as_chunks::<2>().0 {
                    map.insert(
                        pair[0].to_vec(),
                        Entry::new(Value::String(pair[1].to_vec())),
                    );
                }
                OK
            }
            (b"GET", 1) | (b"MGET", _) => {
                let get = |key: &[u8]| match map.get(key).map(|e| &e.value) {
                    Some(Value::String(v)) => Owned(v.clone()),
                    Some(_) if cmd == b"GET" => WRONG,
                    _ => Null,
                };
                if cmd == b"GET" {
                    get(k)
                } else {
                    Array(a.iter().map(|key| get(key)).collect())
                }
            }
            (b"INCR", 1) | (b"INCRBY", 2) => {
                let Some(delta) = a.get(1).map_or(Some(1), |v| number(v)) else {
                    return NUMBER;
                };
                let e = map
                    .entry(k.to_vec())
                    .or_insert_with(|| Entry::new(Value::String(vec![b'0'])));
                let Value::String(v) = &mut e.value else {
                    return WRONG;
                };
                let Some(n) = number(v).and_then(|i| i.checked_add(delta)) else {
                    return NUMBER;
                };
                *v = n.to_string().into_bytes();
                Integer(n)
            }
            (b"SADD", 2..) => {
                let e = map
                    .entry(k.to_vec())
                    .or_insert_with(|| Entry::new(Value::Set(Default::default())));
                let Value::Set(s) = &mut e.value else {
                    return WRONG;
                };
                let old = s.len();
                for member in &a[1..] {
                    s.insert(member);
                }
                Integer((s.len() - old) as i64)
            }
            (b"SMEMBERS" | b"SCARD", 1) | (b"SISMEMBER", 2) | (b"SREM", 2..) => {
                let Some(e) = map.get_mut(k) else {
                    return if cmd == b"SMEMBERS" {
                        Set(vec![])
                    } else {
                        Integer(0)
                    };
                };
                let Value::Set(s) = &mut e.value else {
                    return WRONG;
                };
                match cmd {
                    b"SCARD" => Integer(s.len() as i64),
                    b"SMEMBERS" => Set(s.iter().cloned().map(Owned).collect()),
                    b"SISMEMBER" => Integer(s.contains(a[1]) as i64),
                    _ => {
                        let count = a[1..].iter().filter(|&&v| s.remove(v)).count();
                        if s.is_empty() {
                            map.remove(k);
                        }
                        Integer(count as i64)
                    }
                }
            }
            (b"LPUSH" | b"RPUSH", 2..) => {
                let e = map
                    .entry(k.to_vec())
                    .or_insert_with(|| Entry::new(Value::List(Default::default())));
                let Value::List(q) = &mut e.value else {
                    return WRONG;
                };
                for v in &a[1..] {
                    if cmd == b"LPUSH" {
                        q.push_front(v.to_vec());
                    } else {
                        q.push_back(v.to_vec());
                    }
                }
                db.changed.notify_waiters();
                Integer(q.len() as i64)
            }
            (b"LLEN" | b"LPOP" | b"RPOP", 1) | (b"LINDEX", 2) | (b"LRANGE" | b"LREM", 3) => {
                let mut empty = Entry::new(Value::List(Default::default()));
                let e = map.get_mut(k).unwrap_or(&mut empty);
                let Value::List(q) = &mut e.value else {
                    return WRONG;
                };
                let len = q.len();
                let Some(n) = a.get(1).map_or(Some(0), |v| number(v)) else {
                    return NUMBER;
                };
                let result = match cmd {
                    b"LLEN" => Integer(len as i64),
                    b"LINDEX" => q.get(index(n, len) as usize).cloned().map_or(Null, Owned),
                    b"LRANGE" => {
                        let Some(end) = number(a[2]) else {
                            return NUMBER;
                        };
                        let start = index(n, len).max(0) as usize;
                        let stop = index(end, len).saturating_add(1).clamp(0, len as i64) as usize;
                        Array(
                            q.iter()
                                .skip(start)
                                .take(stop.saturating_sub(start))
                                .cloned()
                                .map(Owned)
                                .collect(),
                        )
                    }
                    b"LREM" => {
                        let mut left = if n == 0 { u64::MAX } else { n.unsigned_abs() };
                        if n < 0 {
                            q.reverse();
                        }
                        q.retain(|v| {
                            if left > 0 && v == a[2] {
                                left -= 1;
                                false
                            } else {
                                true
                            }
                        });
                        if n < 0 {
                            q.reverse();
                        }
                        Integer((len - q.len()) as i64)
                    }
                    b"LPOP" => q.pop_front().map_or(Null, Owned),
                    _ => q.pop_back().map_or(Null, Owned),
                };
                if q.is_empty() {
                    map.remove(k);
                }
                result
            }
            _ => Error("ERR unknown command or wrong number of arguments"),
        }
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::*;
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
        let worker = store.clone();
        let wait = tokio::spawn(async move { worker.brpop(0, &[b"queue", b"0"]).await });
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
                .submit(64 * 1024 * 1024 + 1, |c| {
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
mod list_journal_tests {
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
    fn endpoint_and_ttl_journals_are_independent_of_queue_length() {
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
                let Before::List { delta, .. } = journal.get(&(0, b"q".to_vec())).unwrap() else {
                    panic!("full snapshot on list fast path")
                };
                let delta = delta.lock().unwrap();
                assert_eq!(delta.0.len(), 2);
                let mut changes = vec![];
                let map = store.0.databases[0].keys.lock().unwrap();
                crate::persistence::list_changes(
                    0,
                    b"q",
                    None,
                    Some(map[b"q".as_slice()].expires),
                    &delta,
                    &mut changes,
                )?;
                assert_eq!(changes.len(), 3); // One insert, one removal and metadata.
                Ok(())
            })
            .unwrap();
        assert_eq!(run(&store, b"LLEN", &[b"q"]), b":10000\r\n");
        let map = store.0.databases[0].keys.lock().unwrap();
        assert!(matches!(&map[b"q".as_slice()].value, Value::List(list) if list.1.is_none()));
    }
    #[test]
    fn failed_incremental_and_promoted_groups_restore_payloads_positions_and_ttl() {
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
                        matches!(&entry.value, Value::List(list) if list.0.iter().map(|(id,v)| (*id,v.as_slice())).collect::<Vec<_>>() == vec![(0,b"a".as_slice()),(1,b"b".as_slice()),(2,b"a".as_slice())] && list.1.is_none())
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
    fn expiry_during_a_group_promotes_the_original_list_before_purging() {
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

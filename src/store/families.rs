//! Key lifecycle for typed family operations. Family executors see collection
//! values, never raw database maps; mutable views always pass journal boundaries.
use super::*;
use crate::command::Access;

macro_rules! collection {
    ($method:ident,$family:ident,$variant:ident) => {
        pub(super) fn $method(
            &mut self,
            key: &[u8],
            operation: Access<crate::$family::Read<'_>, crate::$family::Write<'_>>,
        ) -> Reply<'static> {
            self.expire(key);
            match operation {
                Access::Read(operation) => {
                    let empty = crate::$family::$variant::default();
                    match self.get(key) {
                        Some(Entry {
                            value: Value::$variant(value),
                            ..
                        }) => operation.execute(value),
                        None => operation.execute(&empty),
                        _ => WRONG,
                    }
                }
                Access::Write(operation) => {
                    let mut empty = Entry::new(Value::$variant(Default::default()));
                    let entry = self.get_mut(key).unwrap_or(&mut empty);
                    let Value::$variant(value) = &mut entry.value else {
                        return WRONG;
                    };
                    let reply = operation.execute(value);
                    if value.is_empty() {
                        self.remove(key);
                    } else if !self.contains_key(key) {
                        self.insert(key.to_vec(), empty);
                    }
                    reply
                }
            }
        }
    };
}
impl Keyspace<'_, '_> {
    collection!(hash, hash, Hash);
    collection!(set, set, Set);
    pub(super) fn sorted_set(
        &mut self,
        key: &[u8],
        operation: Access<crate::sorted_set::Read<'_>, crate::sorted_set::Write<'_>>,
    ) -> Reply<'static> {
        self.expire(key);
        match operation {
            Access::Read(op) => match self.get(key).map(|entry| &entry.value) {
                Some(Value::SortedSet(set)) => op.execute(set),
                None => op.execute(&Default::default()),
                _ => WRONG,
            },
            Access::Write(op) => self.write_sorted(key, op),
        }
    }
    pub(super) fn lists(
        &mut self,
        key: &[u8],
        operation: Access<crate::list::Read<'_>, crate::list::Write<'_>>,
        db: &Database,
    ) -> Reply<'static> {
        self.expire(key);
        if self.commands.store.is_persistent() {
            let pushes = matches!(&operation, Access::Write(op) if op.pushes());
            let reply = self.disk_list(key, operation);
            if pushes && !reply.is_error() {
                db.changed.notify_waiters();
            }
            return reply;
        }
        match operation {
            Access::Read(operation) => {
                let empty = crate::list::List::default();
                match self.get(key) {
                    Some(Entry {
                        value: Value::List(list),
                        ..
                    }) => operation.execute(list),
                    Some(_) => WRONG,
                    None => operation.execute(&empty),
                }
            }
            Access::Write(operation) => {
                let pushes = operation.pushes();
                let reply = self.list(key, operation);
                if pushes && !reply.is_error() {
                    db.changed.notify_waiters();
                }
                reply
            }
        }
    }
    pub(super) fn keys(
        &mut self,
        operation: crate::keys::Op<'_>,
        now: SystemTime,
    ) -> Reply<'static> {
        use crate::keys::{Condition, Op};
        match operation {
            Op::Delete(keys) => {
                for key in keys {
                    self.expire(key);
                }
                Integer(
                    keys.iter()
                        .filter(|&&key| self.remove(key).is_some())
                        .count() as i64,
                )
            }
            Op::Exists(keys) => {
                for key in keys {
                    self.expire(key);
                }
                Integer(keys.iter().filter(|&&key| self.contains_key(key)).count() as i64)
            }
            Op::Type(key) => {
                self.expire(key);
                Simple(self.get(key).map_or("none", |entry| entry.value.kind()))
            }
            Op::Ttl { key, milliseconds } => {
                self.expire(key);
                match self.get(key) {
                    None => Integer(-2),
                    Some(entry) => Integer(entry.expires.map_or(-1, |t| {
                        let ms = t.duration_since(now).unwrap_or_default().as_millis();
                        (if milliseconds { ms } else { (ms + 500) / 1000 }).min(i64::MAX as u128)
                            as i64
                    })),
                }
            }
            Op::Persist(key) => {
                self.expire(key);
                let changed = self.get(key).is_some_and(|entry| entry.expires.is_some());
                if changed {
                    self.set_expiry(key, None);
                }
                Integer(changed as i64)
            }
            Op::Expire {
                key,
                duration,
                milliseconds,
                condition,
            } => {
                self.expire(key);
                let Some(entry) = self.get(key) else {
                    return Integer(0);
                };
                if matches!(condition, Some(Condition::Nx)) && entry.expires.is_some()
                    || matches!(condition, Some(Condition::Xx)) && entry.expires.is_none()
                {
                    return Integer(0);
                }
                if duration <= 0 {
                    self.remove(key);
                } else {
                    let Some(end) = crate::strings::deadline(now, duration, milliseconds) else {
                        return NUMBER;
                    };
                    self.set_expiry(key, Some(end));
                }
                Integer(1)
            }
        }
    }
    pub(super) fn strings(&mut self, operation: crate::strings::Op<'_>) -> Reply<'static> {
        use crate::strings::Op;
        match operation {
            Op::Get(key) => {
                self.expire(key);
                match self.get(key).map(|e| &e.value) {
                    Some(Value::String(v)) => Owned(v.clone()),
                    Some(_) => WRONG,
                    None => Null,
                }
            }
            Op::GetMany(keys) => {
                for key in keys {
                    self.expire(key);
                }
                Array(
                    keys.iter()
                        .map(|key| match self.get(*key).map(|e| &e.value) {
                            Some(Value::String(v)) => Owned(v.clone()),
                            _ => Null,
                        })
                        .collect(),
                )
            }
            Op::Set {
                key,
                value,
                condition,
                expires,
            } => {
                self.expire(key);
                if condition.is_some_and(|exists| exists != self.contains_key(key)) {
                    return Null;
                }
                self.insert(
                    key.to_vec(),
                    Entry {
                        value: Value::String(value.to_vec()),
                        expires,
                    },
                );
                OK
            }
            Op::SetMany(values) => {
                for pair in values.as_chunks::<2>().0 {
                    self.insert(
                        pair[0].to_vec(),
                        Entry::new(Value::String(pair[1].to_vec())),
                    );
                }
                OK
            }
            Op::Increment { key, delta } => {
                self.expire(key);
                let entry = self
                    .entry(key.to_vec())
                    .or_insert_with(|| Entry::new(Value::String(vec![b'0'])));
                let Value::String(value) = &mut entry.value else {
                    return WRONG;
                };
                let Some(n) = number(value).and_then(|n| n.checked_add(delta)) else {
                    return NUMBER;
                };
                *value = n.to_string().into_bytes();
                Integer(n)
            }
        }
    }
}

impl Keyspace<'_, '_> {
    pub(super) fn bitfield(&mut self, cmd: &[u8], a: &[&[u8]]) -> Reply<'static> {
        let Some(key) = a.first() else {
            return Error(if cmd == b"BITFIELD" {
                "ERR wrong number of arguments for 'bitfield' command"
            } else {
                "ERR wrong number of arguments for 'bitfield_ro' command"
            });
        };
        let operation = match crate::bitfield::Bitfield::parse(&a[1..], cmd == b"BITFIELD_RO") {
            Ok(op) => op,
            Err(error) => return error,
        };
        self.expire(key);
        if !operation.writes() {
            return match self.get(*key).map(|entry| &entry.value) {
                Some(Value::String(data)) => operation.read(data),
                Some(_) => WRONG,
                None => operation.read(&[]),
            };
        }
        let mut empty = Entry::new(Value::String(vec![]));
        let entry = self.get_mut(key).unwrap_or(&mut empty);
        let Value::String(data) = &mut entry.value else {
            return WRONG;
        };
        let reply = operation.execute(data);
        if !reply.is_error() && !self.contains_key(*key) {
            self.insert(key.to_vec(), empty);
        }
        reply
    }
    pub(super) fn scan(&mut self, a: &[&[u8]]) -> Reply<'static> {
        let Some(cursor) = a.first() else {
            return Error("ERR wrong number of arguments for 'scan' command");
        };
        let scan = match crate::scan::cursor(cursor)
            .and_then(|cursor| crate::scan::Scan::parse_options(cursor, &a[1..], true))
        {
            Ok(scan) => scan,
            Err(error) => return error,
        };
        self.purge();
        let workers = self
            .commands
            .companion()
            .map(|w| w.0.databases[self.db].keys.lock().unwrap());
        let now = self.commands.now.get();
        let extra = workers
            .iter()
            .flat_map(|m| m.iter())
            .filter(|(k, v)| !companion::summary_key(k) && v.live(now));
        scan.page(
            self.iter()
                .chain(extra)
                .map(|(key, entry)| (key.as_slice(), entry)),
            |key, entry| {
                if scan
                    .key_type
                    .is_none_or(|t| t.eq_ignore_ascii_case(entry.value.kind().as_bytes()))
                {
                    vec![Owned(key.to_vec())]
                } else {
                    vec![]
                }
            },
        )
    }
    pub(super) fn scan_collection(&mut self, cmd: &[u8], a: &[&[u8]]) -> Reply<'static> {
        let operation = match crate::scan::Collection::parse(cmd, a) {
            Ok(op) => op,
            Err(error) => return error,
        };
        self.expire(operation.key);
        let Some(entry) = self.get(operation.key) else {
            return crate::scan::Scan::empty_reply();
        };
        use crate::scan::CollectionKind;
        if !matches!(
            (&entry.value, &operation.kind),
            (Value::Set(_), CollectionKind::Set)
                | (Value::Hash(_), CollectionKind::Hash)
                | (Value::SortedSet(_), CollectionKind::SortedSet)
        ) {
            return WRONG;
        }
        let scan = match operation.options() {
            Ok(scan) => scan,
            Err(error) => return error,
        };
        match &entry.value {
            Value::Set(set) => set.scan(&scan),
            Value::Hash(hash) => hash.scan(&scan),
            Value::SortedSet(set) => set.scan(&scan),
            _ => unreachable!(),
        }
    }
}

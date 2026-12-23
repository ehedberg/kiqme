//! The mutable database view used by command handlers. Cached writes capture
//! before-images; persistent list payloads change in the group redb transaction.
use super::*;
use std::{collections::hash_map, ops::Deref};

pub(super) struct Keyspace<'a, 's> {
    raw: &'a mut HashMap<Data, Entry>,
    pub(super) commands: &'a Commands<'s>,
    pub(super) db: usize,
    touched: HashMap<Data, u64>,
}
impl<'a, 's> Keyspace<'a, 's> {
    pub(super) fn new(
        raw: &'a mut HashMap<Data, Entry>,
        commands: &'a Commands<'s>,
        db: usize,
    ) -> Self {
        Self {
            raw,
            commands,
            db,
            touched: HashMap::new(),
        }
    }
    fn track_bytes(&mut self, key: &[u8]) {
        if !self.touched.contains_key(key) {
            self.touched.insert(
                key.to_vec(),
                self.raw
                    .get(key)
                    .map_or(0, |entry| entry.payload_bytes(key)),
            );
        }
    }
    fn record(&mut self, key: &[u8]) {
        self.track_bytes(key);
        self.commands.record(self.db, key, self.raw);
    }

    pub(super) fn write_sorted(
        &mut self,
        key: &[u8],
        op: crate::sorted_set::Write<'_>,
    ) -> Reply<'static> {
        self.track_bytes(key);
        let existing = self.raw.contains_key(key);
        let mut empty = Entry::new(Value::SortedSet(Default::default()));
        let entry = self.raw.get_mut(key).unwrap_or(&mut empty);
        let Value::SortedSet(set) = &mut entry.value else {
            return WRONG;
        };
        let reply = if existing && self.commands.store.is_persistent() {
            let mut journal = self.commands.journal.borrow_mut();
            let image = journal
                .entry((self.db, key.to_vec()))
                .or_insert_with(|| BeforeImage::SortedMembers(Default::default()));
            let undo = match image {
                BeforeImage::SortedMembers(undo) => Some(undo),
                BeforeImage::Full(_) => None,
            };
            op.execute(set, undo)
        } else {
            op.execute(set, None)
        };
        if set.is_empty() {
            self.remove(key);
        } else if !self.contains_key(key) {
            self.insert(key.to_vec(), empty);
        }
        reply
    }
    pub(super) fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.record(key);
        self.raw.get_mut(key)
    }
    pub(super) fn set_expiry(&mut self, key: &[u8], expires: Option<SystemTime>) {
        self.record(key);
        if let Some(entry) = self.raw.get_mut(key) {
            entry.expires = expires;
        }
    }
    pub(super) fn insert(&mut self, key: Data, value: Entry) {
        self.record(&key);
        if matches!(
            self.raw.get(key.as_slice()).map(|e| &e.value),
            Some(Value::DiskList(_))
        ) {
            self.commands.delete_list(self.db, &key);
        }
        self.raw.insert(key, value);
    }
    pub(super) fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        self.record(key);
        if matches!(
            self.raw.get(key).map(|e| &e.value),
            Some(Value::DiskList(_))
        ) {
            self.commands.delete_list(self.db, key);
        }
        self.raw.remove(key)
    }
    pub(super) fn entry(&mut self, key: Data) -> hash_map::Entry<'_, Data, Entry> {
        self.record(&key);
        self.raw.entry(key)
    }
    pub(super) fn clear(&mut self) {
        for key in self.raw.keys().cloned().collect::<Vec<_>>() {
            self.remove(&key);
        }
    }
    pub(super) fn expire(&mut self, key: &[u8]) {
        if self
            .raw
            .get(key)
            .is_some_and(|entry| !entry.live(self.commands.now.get()))
        {
            self.remove(key);
        }
    }
    pub(super) fn purge(&mut self) {
        let keys: Vec<_> = self
            .raw
            .iter()
            .filter(|(_, entry)| !entry.live(self.commands.now.get()))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.remove(&key);
        }
    }
    pub(super) fn disk_list(
        &mut self,
        key: &[u8],
        operation: crate::command::Access<crate::list::Read<'_>, crate::list::Write<'_>>,
    ) -> Reply<'static> {
        use crate::command::Access;
        let mut list = match self.raw.get(key).map(|e| &e.value) {
            Some(Value::DiskList(list)) => list.clone(),
            Some(_) => return WRONG,
            None => Default::default(),
        };
        let original = list.clone();
        let writes = matches!(operation, Access::Write(_));
        if writes {
            self.record(key);
        }
        let result = self
            .commands
            .with_disk(|tx| list.execute(tx, self.db, key, operation));
        let Some(reply) = self.commands.storage_result(result) else {
            return Error("ERR persistent storage failed");
        };
        if writes && !reply.is_error() {
            if list != original {
                self.commands.disk_dirty.set(true);
            }
            if list.len == 0 {
                self.raw.remove(key);
            } else {
                let entry = self
                    .raw
                    .entry(key.to_vec())
                    .or_insert_with(|| Entry::new(Value::DiskList(Default::default())));
                entry.value = Value::DiskList(list);
            }
        }
        reply
    }
    pub(super) fn list(&mut self, key: &[u8], operation: crate::list::Write<'_>) -> Reply<'static> {
        if self.commands.store.is_persistent() {
            return self.disk_list(key, crate::command::Access::Write(operation));
        }
        self.record(key);
        let mut empty = Entry::new(Value::List(Default::default()));
        let mut missing = false;
        let entry = match self.raw.get_mut(key) {
            Some(entry) => entry,
            None => {
                missing = true;
                &mut empty
            }
        };
        let Value::List(list) = &mut entry.value else {
            return WRONG;
        };
        let reply = operation.execute(list);
        if list.is_empty() {
            if !missing {
                self.raw.remove(key);
            }
        } else if missing {
            self.raw.insert(key.to_vec(), empty);
        }
        reply
    }
}
impl Drop for Keyspace<'_, '_> {
    fn drop(&mut self) {
        if self.touched.is_empty() {
            return;
        }
        let before = self.touched.values().sum();
        let after = self
            .touched
            .keys()
            .map(|key| {
                self.raw
                    .get(key)
                    .map_or(0, |entry| entry.payload_bytes(key))
            })
            .sum();
        self.commands.metrics().dataset_change(before, after);
    }
}
impl Deref for Keyspace<'_, '_> {
    type Target = HashMap<Data, Entry>;
    fn deref(&self) -> &Self::Target {
        self.raw
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn image(databases: &[HashMap<Data, Entry>; 16]) -> Vec<crate::persistence::Change> {
        let mut records = vec![];
        for (db, entries) in databases.iter().enumerate() {
            for (key, entry) in entries {
                crate::persistence::diff(db, key, None, Some(entry), &mut records).unwrap();
            }
        }
        records.sort();
        records
    }
    fn cache(store: &Store) -> [HashMap<Data, Entry>; 16] {
        std::array::from_fn(|db| store.0.databases[db].keys.lock().unwrap().clone())
    }
    fn mutate(commands: &Commands<'_>) {
        let store = commands.store;
        let mut raw = store.0.databases[0].keys.lock().unwrap();
        let mut keys = Keyspace::new(&mut raw, commands, 0);
        keys.insert(
            b"inserted".to_vec(),
            Entry::new(Value::String(b"new".to_vec())),
        );
        keys.entry(b"vacant".to_vec())
            .or_insert_with(|| Entry::new(Value::String(b"entry".to_vec())));
        keys.get_mut(b"updated").unwrap().value = Value::String(b"changed".to_vec());
        keys.remove(b"removed");
        keys.set_expiry(
            b"metadata",
            Some(SystemTime::now() + Duration::from_secs(3600)),
        );
        keys.list(
            b"q",
            crate::list::Write::Push {
                front: true,
                values: &[b"new"],
            },
        );
        // Generic replacement must remove any direct list elements at commit.
        let mut replacement = crate::hash::Hash::default();
        replacement.insert(b"field".to_vec(), b"value".to_vec());
        keys.get_mut(b"q").unwrap().value = Value::Hash(replacement);
        keys.purge();
        drop(keys);
        drop(raw);
        let mut raw = store.0.databases[1].keys.lock().unwrap();
        Keyspace::new(&mut raw, commands, 1).clear();
    }
    #[test]
    fn mutation_boundaries_commit_and_rollback_without_command_classification() {
        for fail in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("boundaries.redb");
            let store = Store::open(&path).unwrap();
            store
                .with_commands(true, |c| {
                    for key in [b"updated".as_slice(), b"removed", b"metadata"] {
                        c.execute(0, b"SET", &[key, b"old"]);
                    }
                    c.execute(0, b"RPUSH", &[b"q", b"a", b"b"]);
                    c.execute(1, b"SET", &[b"cleared", b"old"]);
                    c.execute(0, b"SET", &[b"expired", b"old", b"PX", b"60000"]);
                    Ok(())
                })
                .unwrap();
            let before = image(&cache(&store));
            if fail {
                store
                    .0
                    .persistence
                    .as_ref()
                    .unwrap()
                    .fail_commit
                    .store(true, Ordering::Relaxed);
            }
            let result = store.with_commands(true, |c| {
                c.now.set(SystemTime::now() + Duration::from_secs(61));
                // No command decoder, names, arity table, or capture classification.
                mutate(c);
                Ok(())
            });
            assert_eq!(result.is_err(), fail);
            let after = cache(&store);
            if fail {
                assert_eq!(image(&after), before);
            } else {
                assert!(
                    matches!(&after[0][b"updated".as_slice()].value,Value::String(value) if value==b"changed")
                );
                assert!(
                    matches!(&after[0][b"q".as_slice()].value,Value::Hash(hash) if hash.entries()[b"field".as_slice()]==b"value")
                );
                assert!(after[0].contains_key(b"vacant".as_slice()));
                assert!(after[0].contains_key(b"inserted".as_slice()));
                assert!(!after[0].contains_key(b"expired".as_slice()));
                assert!(!after[0].contains_key(b"removed".as_slice()));
                assert!(after[0][b"metadata".as_slice()].expires.is_some());
                assert!(after[1].is_empty());
            }
            let expected = image(&after);
            drop(store);
            // Read raw recovered records, before startup expiry can mask missed deletes.
            let (_disk, loaded) = crate::persistence::Persistence::open(
                &path,
                Store::DEFAULT_CACHE_BYTES,
                OpenMode::Standalone,
            )
            .unwrap();
            assert_eq!(image(&loaded), expected);
        }
    }
}

#[cfg(test)]
mod read_tests {
    use super::*;
    #[test]
    fn typed_reads_do_not_take_mutable_views_or_snapshot_live_collections() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("read.redb")).unwrap();
        store
            .with_commands(true, |c| {
                c.execute(0, b"SET", &[b"s", b"value"]);
                c.execute(0, b"RPUSH", &[b"q", b"a", b"b"]);
                c.execute(0, b"HSET", &[b"h", b"field", b"value"]);
                c.execute(0, b"SADD", &[b"set", b"member"]);
                c.execute(0, b"ZADD", &[b"z", b"1", b"member"]);
                Ok(())
            })
            .unwrap();
        store
            .with_commands(true, |c| {
                type Request<'a> = (&'a [u8], &'a [&'a [u8]]);
                let reads: &[Request<'_>] = &[
                    (b"GET", &[b"s"]),
                    (b"MGET", &[b"s", b"q"]),
                    (b"EXISTS", &[b"q", b"h"]),
                    (b"LLEN", &[b"q"]),
                    (b"LRANGE", &[b"q", b"0", b"-1"]),
                    (b"LINDEX", &[b"q", b"0"]),
                    (b"HGET", &[b"h", b"field"]),
                    (b"HGETALL", &[b"h"]),
                    (b"SCARD", &[b"set"]),
                    (b"SMEMBERS", &[b"set"]),
                    (b"ZCARD", &[b"z"]),
                    (b"ZRANGE", &[b"z", b"0", b"-1"]),
                    (b"HSCAN", &[b"h", b"0"]),
                    (b"SSCAN", &[b"set", b"0"]),
                    (b"ZSCAN", &[b"z", b"0"]),
                    (b"BITFIELD_RO", &[b"s", b"GET", b"u8", b"0"]),
                    (b"BITFIELD", &[b"s", b"GET", b"u8", b"0"]),
                    (b"SCAN", &[b"0"]),
                    (b"INFO", &[]),
                    (b"TYPE", &[b"q"]),
                    (b"PTTL", &[b"q"]),
                ];
                for (command, args) in reads {
                    assert!(!c.execute(0, command, args).is_error());
                    assert!(
                        c.journal.borrow().is_empty(),
                        "read created a before-image: {}",
                        String::from_utf8_lossy(command)
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}

pub(crate) mod header;
mod startup;
use crate::store::{Data, Entry, SnapshotStatus, Value};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::OpenOptions,
    io,
    path::Path,
    time::{Duration, UNIX_EPOCH},
};

pub(crate) const SUMMARY: TableDefinition<&[u8], &[u8]> = TableDefinition::new("busy_summary");
const RECORDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kiqme_records");
const SCHEMA: TableDefinition<u8, u64> = TableDefinition::new("kiqme_schema");
const VERSION: u64 = 3;
const PAIR: TableDefinition<u8, u128> = TableDefinition::new("kiqme_pair");
const WORKERS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("snapshot_workers");
const SIGNALS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("snapshot_signals");
type Databases = [HashMap<Data, Entry>; 16];
pub(crate) type Change = (Vec<u8>, Option<Vec<u8>>);
#[derive(Clone, Copy)]
pub(crate) enum OpenMode {
    Standalone,
    Bootstrap,
    Paired(u128),
}

pub(crate) struct Persistence {
    pub(crate) db: std::sync::Arc<redb::Database>,
    #[cfg(test)]
    pub(crate) commits: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(crate) pause:
        std::sync::Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    #[cfg(test)]
    pub(crate) fail_commit: std::sync::atomic::AtomicBool,
}
fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("persistent storage: {e}"))
}
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid kiqme persistent record",
    )
}
impl Persistence {
    pub(crate) fn snapshot(
        &self,
        path: &Path,
        views: Option<(redb::ReadTransaction, redb::ReadTransaction)>,
        mut after_batch: impl FnMut(),
    ) -> io::Result<SnapshotStatus> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        #[cfg(unix)]
        let directory = std::fs::File::open(parent)?;
        let temp = tempfile::NamedTempFile::new_in(parent)?;
        let mut builder = redb::Database::builder();
        builder.set_cache_size(crate::store::Store::DEFAULT_CACHE_BYTES);
        let target = builder
            .create_with_backend(redb::backends::FileBackend::new(
                temp.as_file().try_clone()?,
            ))
            .map_err(error)?;
        // Keep a single source view across tables and destination commits.
        let (read, worker) = match views {
            Some((data, workers)) => (data, Some(workers)),
            None => (self.db.begin_read().map_err(error)?, None),
        };
        let mut write = target.begin_write().map_err(error)?;
        write
            .open_table(SCHEMA)
            .map_err(error)?
            .insert(0, VERSION)
            .map_err(error)?;
        let mut bytes = 0;
        let mut tables = vec![
            (&read, RECORDS, RECORDS),
            (
                &read,
                crate::disk_list::ELEMENTS,
                crate::disk_list::ELEMENTS,
            ),
        ];
        if let Some(worker) = &worker {
            tables.push((worker, SUMMARY, SUMMARY));
            tables.push((worker, RECORDS, WORKERS));
            tables.push((worker, crate::disk_list::ELEMENTS, SIGNALS));
            write
                .open_table(PAIR)
                .map_err(error)?
                .insert(1, 1)
                .map_err(error)?;
        }
        for (view, src, definition) in tables {
            let source = view.open_table(src).map_err(error)?;
            let mut table = write.open_table(definition).map_err(error)?;
            for row in source.iter().map_err(error)? {
                let (key, value) = row.map_err(error)?;
                table.insert(key.value(), value.value()).map_err(error)?;
                bytes += key.value().len() + value.value().len();
                if bytes >= 8 * 1024 * 1024 {
                    drop(table);
                    write.commit().map_err(error)?;
                    after_batch();
                    write = target.begin_write().map_err(error)?;
                    table = write.open_table(definition).map_err(error)?;
                    bytes = 0;
                }
            }
        }
        write.commit().map_err(error)?;
        drop(read);
        drop(target);
        temp.as_file().sync_all()?;
        temp.persist_noclobber(path).map_err(|e| e.error)?;
        #[cfg(unix)]
        if let Err(error) = directory.sync_all() {
            return Ok(SnapshotStatus::DirectorySyncFailed(error));
        }
        Ok(SnapshotStatus::Synced)
    }

    pub(crate) fn open(
        path: &Path,
        cache_bytes: usize,
        mode: OpenMode,
    ) -> io::Result<(Self, Databases)> {
        let mut builder = redb::Database::builder();
        builder.set_cache_size(cache_bytes);
        builder.set_check_integrity_on_open(true);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(!matches!(mode, OpenMode::Paired(_)))
            .truncate(false)
            .open(path)?;
        let id = header::read(&file)?;
        let wrong_mode = || error("paired storage requires RecoveryCoordinator::paired");
        match mode {
            OpenMode::Paired(expected) if id != Some(expected) => {
                return Err(error("companion identity mismatch"));
            }
            OpenMode::Standalone if id.is_some() => return Err(wrong_mode()),
            _ => {}
        }
        let backend = startup::Startup::with_prefix(
            redb::backends::FileBackend::new(file),
            if id.is_some() { header::SIZE } else { 0 },
        );
        let db = builder
            .create_with_backend(backend.clone())
            .map_err(error)?;
        backend.finish().map_err(error)?;
        // Reject snapshots and journals before load can initialize tables
        // or the standalone store can expire records.
        if !matches!(mode, OpenMode::Paired(_)) {
            use redb::TableHandle;
            let read = db.begin_read().map_err(error)?;
            for table in read.list_tables().map_err(error)? {
                if table.name() == "kiqme_ingress_id"
                    || (matches!(mode, OpenMode::Standalone) && table.name() == PAIR.name())
                {
                    return Err(wrong_mode());
                }
            }
        }
        let (disk, maps) = Self::load(std::sync::Arc::new(db))?;
        if let Some(id) = id {
            disk.verify_pair(id)?;
        }
        Ok((disk, maps))
    }

    pub(crate) fn load(db: std::sync::Arc<redb::Database>) -> io::Result<(Self, Databases)> {
        let mut write = db.begin_write().map_err(error)?;
        write
            .set_durability(redb::Durability::Immediate)
            .map_err(error)?;
        {
            let mut schema = write.open_table(SCHEMA).map_err(error)?;
            let version = schema.get(0).map_err(error)?.map(|v| v.value());
            if version.is_some_and(|v| v != VERSION) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unsupported kiqme storage schema version",
                ));
            }
            write
                .open_table(crate::disk_list::ELEMENTS)
                .map_err(error)?;
            write.open_table(SUMMARY).map_err(error)?;
            let records = write.open_table(RECORDS).map_err(error)?;
            if version.is_none() {
                if !records.is_empty().map_err(error)? {
                    return Err(invalid());
                }
                schema.insert(0, VERSION).map_err(error)?;
            }
        }
        write.commit().map_err(error)?;
        let mut maps: Databases = std::array::from_fn(|_| HashMap::new());
        let mut strings = HashSet::new();
        {
            let read = db.begin_read().map_err(error)?;
            let table = read.open_table(RECORDS).map_err(error)?;
            for row in table.iter().map_err(error)? {
                let (key, value) = row.map_err(error)?;
                let (db, key, tag, identity) = decode_key(key.value())?;
                let data = value.value();
                if tag == 0 {
                    if !identity.is_empty() {
                        return Err(invalid());
                    }
                    maps[db].insert(key.to_vec(), decode_meta(data)?);
                    continue;
                }
                let entry = maps[db].get_mut(key).ok_or_else(invalid)?;
                match (&mut entry.value, tag) {
                    (Value::String(v), 1) if identity.is_empty() => {
                        strings.insert((db, key.to_vec()));
                        *v = data.to_vec();
                    }
                    (Value::Hash(v), 3) => {
                        v.insert(identity.to_vec(), data.to_vec());
                    }
                    (Value::Set(v), 4) if data.is_empty() => {
                        v.insert(identity);
                    }
                    (Value::SortedSet(v), 5) if data.len() == 8 => {
                        let n = f64::from_bits(u64::from_be_bytes(
                            data.try_into().map_err(|_| invalid())?,
                        ));
                        if n.is_nan() {
                            return Err(invalid());
                        }
                        v.insert(identity.to_vec(), n);
                    }
                    _ => return Err(invalid()),
                }
            }
        }
        for (db, entries) in maps.iter().enumerate() {
            for (key, entry) in entries {
                let valid = match &entry.value {
                    Value::String(_) => strings.contains(&(db, key.clone())),
                    Value::List(_) => false,
                    Value::DiskList(v) => v.valid(),
                    Value::Hash(v) => !v.is_empty(),
                    Value::Set(v) => !v.is_empty(),
                    Value::SortedSet(v) => !v.is_empty(),
                };
                if !valid {
                    return Err(invalid());
                }
            }
        }
        {
            let read = db.begin_read().map_err(error)?;
            let elements = read.open_table(crate::disk_list::ELEMENTS).map_err(error)?;
            for (db, entries) in maps.iter().enumerate() {
                for (key, entry) in entries {
                    if let Value::DiskList(list) = &entry.value {
                        for position in [list.left, list.right] {
                            if elements
                                .get(crate::disk_list::element_key(db, key, position)?.as_slice())
                                .map_err(error)?
                                .is_none()
                            {
                                return Err(invalid());
                            }
                        }
                    }
                }
            }
        }
        Ok((
            Self {
                db,
                #[cfg(test)]
                commits: Default::default(),
                #[cfg(test)]
                pause: Default::default(),
                #[cfg(test)]
                fail_commit: std::sync::atomic::AtomicBool::new(false),
            },
            maps,
        ))
    }
    pub(crate) fn preflight(path: &Path, expected: Option<u128>) -> io::Result<()> {
        if !path.symlink_metadata()?.is_file() {
            return Err(invalid());
        }
        if let Some(id) = expected {
            return header::verify(path, id);
        }
        let db = redb::Database::builder()
            .open_read_only(path)
            .map_err(error)?;
        let read = db.begin_read().map_err(error)?;
        let version = read
            .open_table(SCHEMA)
            .map_err(error)?
            .get(0)
            .map_err(error)?
            .map(|v| v.value());
        if version != Some(VERSION) {
            return Err(error("unsupported kiqme storage schema version"));
        }
        let pair = read.open_table(PAIR).map_err(error)?;
        if pair.get(1).map_err(error)?.is_none() {
            return Err(error("missing .ingress companion"));
        }
        Ok(())
    }

    pub(crate) fn verify_pair(&self, id: u128) -> io::Result<()> {
        let read = self.db.begin_read().map_err(error)?;
        let pair = read.open_table(PAIR).map_err(error)?;
        if pair.get(0).map_err(error)?.is_none_or(|v| v.value() != id) {
            return Err(error("companion identity mismatch"));
        }
        Ok(())
    }

    pub(crate) fn pair(&self, id: u128, worker: &Self) -> io::Result<()> {
        let tx = self.begin()?;
        let mut pair = tx.open_table(PAIR).map_err(error)?;
        if let Some(saved) = pair.get(0).map_err(error)? {
            if saved.value() != id {
                return Err(error("companion identity mismatch"));
            }
            return Ok(());
        }
        if pair.remove(1).map_err(error)?.is_some() {
            // Restoring a snapshot is repeatable until the new pair ID commits.
            let read = self.db.begin_read().map_err(error)?;
            let dest = worker.begin()?;
            for (src, dst) in [
                (SUMMARY, SUMMARY),
                (WORKERS, RECORDS),
                (SIGNALS, crate::disk_list::ELEMENTS),
            ] {
                let source = read.open_table(src).map_err(error)?;
                let mut out = dest.open_table(dst).map_err(error)?;
                for row in source.iter().map_err(error)? {
                    let (k, v) = row.map_err(error)?;
                    out.insert(k.value(), v.value()).map_err(error)?;
                }
                tx.delete_table(src).map_err(error)?;
            }
            worker.finish(dest)?;
        }
        pair.insert(0, id).map_err(error)?;
        drop(pair);
        self.finish(tx)
    }

    pub(crate) fn begin(&self) -> io::Result<redb::WriteTransaction> {
        let mut write = self.db.begin_write().map_err(error)?;
        write
            .set_durability(redb::Durability::Immediate)
            .map_err(error)?;
        Ok(write)
    }
    pub(crate) fn finish(&self, write: redb::WriteTransaction) -> io::Result<()> {
        #[cfg(test)]
        if self
            .fail_commit
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(io::Error::other("injected storage commit failure"));
        }
        #[cfg(test)]
        let pause = self.pause.lock().unwrap().take();
        #[cfg(test)]
        if let Some((ready, resume)) = pause {
            ready.send(()).unwrap();
            resume.recv().unwrap();
        }
        write.commit().map_err(error)?;
        #[cfg(test)]
        self.commits
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}
pub(crate) fn apply(write: &redb::WriteTransaction, changes: &[Change]) -> io::Result<()> {
    let mut table = write.open_table(RECORDS).map_err(error)?;
    for (key, value) in changes {
        if let Some(value) = value {
            table
                .insert(key.as_slice(), value.as_slice())
                .map_err(error)?;
        } else {
            table.remove(key.as_slice()).map_err(error)?;
        }
    }
    Ok(())
}
pub(crate) fn prefix(db: usize, key: &[u8]) -> io::Result<Vec<u8>> {
    let len = u32::try_from(key.len()).map_err(|_| invalid())?;
    let mut out = vec![db as u8];
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(key);
    Ok(out)
}
fn decode_key(bytes: &[u8]) -> io::Result<(usize, &[u8], u8, &[u8])> {
    if bytes.len() < 6 || bytes[0] >= 16 {
        return Err(invalid());
    }
    let len = u32::from_be_bytes(bytes[1..5].try_into().map_err(|_| invalid())?) as usize;
    let end = 5usize
        .checked_add(len)
        .filter(|n| *n < bytes.len())
        .ok_or_else(invalid)?;
    Ok((
        bytes[0] as usize,
        &bytes[5..end],
        bytes[end],
        &bytes[end + 1..],
    ))
}
fn decode_meta(data: &[u8]) -> io::Result<Entry> {
    if data.len() < 2 {
        return Err(invalid());
    }
    let value = match data[0] {
        1 => Value::String(vec![]),

        3 => Value::Hash(Default::default()),
        4 => Value::Set(Default::default()),
        5 => Value::SortedSet(Default::default()),
        6 => Value::DiskList(crate::disk_list::List::decode(data)?),
        _ => return Err(invalid()),
    };
    let meta_len = if data[0] == 6 {
        data.len() - 48
    } else {
        data.len()
    };
    let expires = match (data[1], meta_len) {
        (0, 2) => None,
        (1, 18) => {
            let ns = u128::from_be_bytes(data[2..18].try_into().map_err(|_| invalid())?);
            let secs = u64::try_from(ns / 1_000_000_000).map_err(|_| invalid())?;
            Some(
                UNIX_EPOCH
                    .checked_add(Duration::new(secs, (ns % 1_000_000_000) as u32))
                    .ok_or_else(invalid)?,
            )
        }
        _ => return Err(invalid()),
    };
    Ok(Entry { value, expires })
}
fn records(db: usize, key: &[u8], entry: Option<&Entry>) -> io::Result<BTreeMap<Vec<u8>, Vec<u8>>> {
    let mut out = BTreeMap::new();
    let Some(entry) = entry else {
        return Ok(out);
    };
    let prefix = prefix(db, key)?;
    let tag = match &entry.value {
        Value::String(_) => 1,
        Value::List(_) => 2,
        Value::DiskList(_) => 6,
        Value::Hash(_) => 3,
        Value::Set(_) => 4,
        Value::SortedSet(_) => 5,
    };
    let mut meta = vec![tag, u8::from(entry.expires.is_some())];
    if let Some(end) = entry.expires {
        meta.extend_from_slice(
            &end.duration_since(UNIX_EPOCH)
                .map_err(error)?
                .as_nanos()
                .to_be_bytes(),
        );
    }
    if let Value::DiskList(list) = &entry.value {
        list.encode(&mut meta);
    }
    let mut meta_key = prefix.clone();
    meta_key.push(0);
    out.insert(meta_key, meta);
    let mut add = |identity: &[u8], value: &[u8]| {
        let mut k = prefix.clone();
        k.push(tag);
        k.extend_from_slice(identity);
        out.insert(k, value.to_vec());
    };
    match &entry.value {
        Value::String(v) => add(&[], v),
        Value::DiskList(_) => (),
        Value::List(v) => {
            for (id, value) in v.entries() {
                add(&((*id as u128) ^ (1u128 << 127)).to_be_bytes(), value);
            }
        }
        Value::Hash(v) => {
            for (field, value) in v.entries() {
                add(field, value);
            }
        }
        Value::Set(v) => {
            for member in v.iter() {
                add(member, &[]);
            }
        }
        Value::SortedSet(v) => {
            for (member, score) in v.entries() {
                add(member, &score.to_bits().to_be_bytes());
            }
        }
    }
    Ok(out)
}
pub(crate) fn sorted_changes(
    db: usize,
    key: &[u8],
    undo: &crate::sorted_set::Undo,
    set: &crate::sorted_set::SortedSet,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
    let mut prefix = prefix(db, key)?;
    prefix.push(5);
    for (member, score) in undo.changes(set) {
        let mut record = prefix.clone();
        record.extend_from_slice(member);
        changes.push((record, score.map(|n| n.to_be_bytes().to_vec())));
    }
    Ok(())
}

pub(crate) fn diff(
    db: usize,
    key: &[u8],
    before: Option<&Entry>,
    after: Option<&Entry>,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
    // List positions are ordered and stable. Merge borrowed entries instead of
    // constructing two complete encoded copies of a potentially large queue.
    if let (Some(before), Some(after)) = (before, after)
        && let (Value::List(old), Value::List(new)) = (&before.value, &after.value)
    {
        let mut prefix = prefix(db, key)?;
        prefix.push(2);
        let mut add = |id: i128, value: Option<&Vec<u8>>| {
            let mut key = prefix.clone();
            key.extend_from_slice(&((id as u128) ^ (1u128 << 127)).to_be_bytes());
            changes.push((key, value.cloned()));
        };
        let mut old = old.entries().iter().peekable();
        let mut new = new.entries().iter().peekable();
        while old.peek().is_some() || new.peek().is_some() {
            match (old.peek(), new.peek()) {
                (Some((a, av)), Some((b, bv))) if a == b => {
                    if av != bv {
                        add(*b, Some(bv));
                    }
                    old.next();
                    new.next();
                }
                (Some((a, _)), Some((b, _))) if a < b => {
                    add(*a, None);
                    old.next();
                }
                (Some((a, _)), None) => {
                    add(*a, None);
                    old.next();
                }
                (_, Some((b, value))) => {
                    add(*b, Some(value));
                    new.next();
                }
                _ => unreachable!(),
            }
        }
        if before.expires != after.expires {
            // Metadata is tiny; reuse the format encoder without visiting elements.
            let entry = Entry {
                value: Value::List(Default::default()),
                expires: after.expires,
            };
            changes.extend(
                records(db, key, Some(&entry))?
                    .into_iter()
                    .map(|(k, v)| (k, Some(v))),
            );
        }
        return Ok(());
    }
    let old = records(db, key, before)?;
    let mut new = records(db, key, after)?;
    for (key, value) in old {
        match new.remove(&key) {
            Some(next) if next != value => changes.push((key, Some(next))),
            None => changes.push((key, None)),
            _ => (),
        }
    }
    changes.extend(new.into_iter().map(|(k, v)| (k, Some(v))));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn list_push_and_pop_change_only_one_element_record() {
        let mut list = crate::list::List::default();
        list.push_back(b"a".to_vec());
        list.push_back(b"b".to_vec());
        let before = Entry {
            value: Value::List(list.clone()),
            expires: None,
        };
        list.push_front(b"new".to_vec());
        let after = Entry {
            value: Value::List(list.clone()),
            expires: None,
        };
        let mut changes = vec![];
        diff(0, b"q", Some(&before), Some(&after), &mut changes).unwrap();
        assert_eq!(changes.len(), 1);
        list.pop_back();
        let popped = Entry {
            value: Value::List(list),
            expires: None,
        };
        changes.clear();
        diff(0, b"q", Some(&after), Some(&popped), &mut changes).unwrap();
        assert_eq!(changes.len(), 1);
        assert!(changes[0].1.is_none());
    }
}

#[cfg(test)]
mod entry_diff_tests {
    use super::*;
    #[test]
    fn collection_updates_and_ttl_changes_write_only_the_changed_record() {
        for kind in [3, 4, 5] {
            let mut before = decode_meta(&[kind, 0]).unwrap();
            match &mut before.value {
                Value::Hash(v) => {
                    v.insert(b"a".to_vec(), b"old".to_vec());
                    v.insert(b"b".to_vec(), b"keep".to_vec());
                }
                Value::Set(v) => {
                    v.insert(b"a");
                    v.insert(b"b");
                }
                Value::SortedSet(v) => {
                    v.insert(b"a".to_vec(), 1.0);
                    v.insert(b"b".to_vec(), 2.0);
                }
                _ => unreachable!(),
            }
            let mut after = before.clone();
            match &mut after.value {
                Value::Hash(v) => {
                    v.insert(b"a".to_vec(), b"new".to_vec());
                }
                Value::Set(v) => {
                    v.remove(b"a");
                }
                Value::SortedSet(v) => {
                    v.insert(b"a".to_vec(), 3.0);
                }
                _ => unreachable!(),
            }
            let mut changes = vec![];
            diff(0, b"key", Some(&before), Some(&after), &mut changes).unwrap();
            assert_eq!(changes.len(), 1);
            let mut expires = after.clone();
            expires.expires = Some(UNIX_EPOCH + Duration::from_secs(100));
            changes.clear();
            diff(0, b"key", Some(&after), Some(&expires), &mut changes).unwrap();
            assert_eq!(changes.len(), 1);
            assert_eq!(changes[0].0.last(), Some(&0));
        }
    }
}

#[cfg(test)]
mod list_merge_tests {
    use super::*;
    #[test]
    fn borrowed_list_merge_matches_record_diff_for_reused_positions_and_ttls() {
        let mut list = crate::list::List::default();
        let mut states = vec![];
        for n in 0..40 {
            if n % 9 == 0 {
                list = Default::default();
            }
            if n % 2 == 0 {
                list.push_front(vec![n, 0, 255]);
            } else {
                list.push_back(vec![n]);
            }
            if n % 3 == 0 {
                list.pop_front();
            }
            if n % 4 == 0 {
                list.pop_back();
            }
            if n % 5 == 0 {
                list.retain(|value| value[0] % 3 != 0);
            }
            states.push(Entry {
                value: Value::List(list.clone()),
                expires: (n % 2 == 0)
                    .then_some(UNIX_EPOCH + Duration::from_secs(123 + u64::from(n))),
            });
        }
        for before in &states {
            for after in &states {
                let old = records(3, b"q\0", Some(before)).unwrap();
                let mut expected = records(3, b"q\0", Some(after)).unwrap();
                let mut reference = vec![];
                for (key, value) in old {
                    match expected.remove(&key) {
                        Some(next) if next != value => reference.push((key, Some(next))),
                        None => reference.push((key, None)),
                        _ => (),
                    }
                }
                reference.extend(expected.into_iter().map(|(k, v)| (k, Some(v))));
                let mut actual = vec![];
                diff(3, b"q\0", Some(before), Some(after), &mut actual).unwrap();
                actual.sort();
                reference.sort();
                assert_eq!(actual, reference);
            }
        }
    }
}

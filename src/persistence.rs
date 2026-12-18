use crate::store::{Data, Entry, Value};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io,
    path::Path,
    time::{Duration, UNIX_EPOCH},
};

const RECORDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kiqme_records");
const SCHEMA: TableDefinition<u8, u64> = TableDefinition::new("kiqme_schema");
const VERSION: u64 = 1;
type Databases = [HashMap<Data, Entry>; 16];
pub(crate) type Change = (Vec<u8>, Option<Vec<u8>>);
pub(crate) struct Persistence {
    db: redb::Database,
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
    pub(crate) fn open(path: &Path) -> io::Result<(Self, Databases)> {
        let mut builder = redb::Database::builder();
        builder.set_check_integrity_on_open(true);
        let db = builder.create(path).map_err(error)?;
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
                    (Value::List(v), 2) if identity.len() == 16 => {
                        let id = (u128::from_be_bytes(identity.try_into().map_err(|_| invalid())?)
                            ^ (1u128 << 127)) as i128;
                        v.0.push_back((id, data.to_vec()));
                    }
                    (Value::Hash(v), 3) => {
                        v.0.insert(identity.to_vec(), data.to_vec());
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
                        v.0.insert(identity.to_vec(), n);
                    }
                    _ => return Err(invalid()),
                }
            }
        }
        for (db, entries) in maps.iter().enumerate() {
            for (key, entry) in entries {
                let valid = match &entry.value {
                    Value::String(_) => strings.contains(&(db, key.clone())),
                    Value::List(v) => !v.is_empty(),
                    Value::Hash(v) => !v.is_empty(),
                    Value::Set(v) => !v.is_empty(),
                    Value::SortedSet(v) => !v.is_empty(),
                };
                if !valid {
                    return Err(invalid());
                }
            }
        }
        Ok((
            Self {
                db,
                #[cfg(test)]
                fail_commit: std::sync::atomic::AtomicBool::new(false),
            },
            maps,
        ))
    }
    pub(crate) fn commit(&self, changes: &[Change]) -> io::Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        if self
            .fail_commit
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(io::Error::other("injected storage commit failure"));
        }
        let mut write = self.db.begin_write().map_err(error)?;
        write
            .set_durability(redb::Durability::Immediate)
            .map_err(error)?;
        {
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
        }
        write.commit().map_err(error)
    }
}
fn prefix(db: usize, key: &[u8]) -> io::Result<Vec<u8>> {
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
        2 => Value::List(Default::default()),
        3 => Value::Hash(Default::default()),
        4 => Value::Set(Default::default()),
        5 => Value::SortedSet(Default::default()),
        _ => return Err(invalid()),
    };
    let expires = match (data[1], data.len()) {
        (0, 2) => None,
        (1, 18) => {
            let ns = u128::from_be_bytes(data[2..].try_into().map_err(|_| invalid())?);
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
        Value::List(v) => {
            for (id, value) in &v.0 {
                add(&((*id as u128) ^ (1u128 << 127)).to_be_bytes(), value);
            }
        }
        Value::Hash(v) => {
            for (field, value) in &v.0 {
                add(field, value);
            }
        }
        Value::Set(v) => {
            for member in v.iter() {
                add(member, &[]);
            }
        }
        Value::SortedSet(v) => {
            for (member, score) in &v.0 {
                add(member, &score.to_bits().to_be_bytes());
            }
        }
    }
    Ok(out)
}
pub(crate) fn diff(
    db: usize,
    key: &[u8],
    before: Option<&Entry>,
    after: Option<&Entry>,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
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
                    v.0.insert(b"a".to_vec(), b"old".to_vec());
                    v.0.insert(b"b".to_vec(), b"keep".to_vec());
                }
                Value::Set(v) => {
                    v.insert(b"a");
                    v.insert(b"b");
                }
                Value::SortedSet(v) => {
                    v.0.insert(b"a".to_vec(), 1.0);
                    v.0.insert(b"b".to_vec(), 2.0);
                }
                _ => unreachable!(),
            }
            let mut after = before.clone();
            match &mut after.value {
                Value::Hash(v) => {
                    v.0.insert(b"a".to_vec(), b"new".to_vec());
                }
                Value::Set(v) => {
                    v.remove(b"a");
                }
                Value::SortedSet(v) => {
                    v.0.insert(b"a".to_vec(), 3.0);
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

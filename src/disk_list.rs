//! Persistent lists keep only metadata in the working set. All element access
//! uses the command group's redb transaction, including reads of earlier writes.
use crate::{
    command::{Access, NUMBER, integer},
    list::{Read, Write},
    resp::Reply::{self, *},
};
use redb::{ReadableTable, TableDefinition, WriteTransaction};
use std::io;

pub(crate) const ELEMENTS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("kiqme_list_elements");
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub(crate) struct List {
    pub(crate) len: u64,
    pub(crate) bytes: u64,
    pub(crate) left: i128,
    pub(crate) right: i128,
}
fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("persistent list: {e}"))
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid persistent list")
}
pub(crate) fn element_key(db: usize, key: &[u8], position: i128) -> io::Result<Vec<u8>> {
    let mut key = crate::persistence::prefix(db, key)?;
    key.extend_from_slice(&((position as u128) ^ (1 << 127)).to_be_bytes());
    Ok(key)
}
fn position(key: &[u8]) -> io::Result<i128> {
    let tail = key
        .get(key.len().checked_sub(16).ok_or_else(invalid)?..)
        .ok_or_else(invalid)?;
    Ok((u128::from_be_bytes(tail.try_into().map_err(|_| invalid())?) ^ (1 << 127)) as i128)
}
pub(crate) fn delete(tx: &WriteTransaction, db: usize, key: &[u8]) -> io::Result<()> {
    let start = element_key(db, key, i128::MIN)?;
    let end = element_key(db, key, i128::MAX)?;
    tx.open_table(ELEMENTS)
        .map_err(error)?
        .retain_in(start.as_slice()..=end.as_slice(), |_, _| false)
        .map_err(error)
}
impl List {
    pub(crate) fn valid(&self) -> bool {
        self.len > 0
            && self.len <= i64::MAX as u64
            && self.bytes <= usize::MAX as u64
            && self.left <= self.right
            && (self.len != 1 || self.left == self.right)
            && self
                .right
                .checked_sub(self.left)
                .is_none_or(|span| span as u128 >= u128::from(self.len - 1))
    }
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.len.to_be_bytes());
        out.extend_from_slice(&self.bytes.to_be_bytes());
        out.extend_from_slice(&self.left.to_be_bytes());
        out.extend_from_slice(&self.right.to_be_bytes());
    }
    pub(crate) fn decode(data: &[u8]) -> io::Result<Self> {
        let offset = match data.get(1) {
            Some(0) => 2,
            Some(1) => 18,
            _ => return Err(invalid()),
        };
        let data = data
            .get(offset..)
            .filter(|d| d.len() == 48)
            .ok_or_else(invalid)?;
        let list = Self {
            len: u64::from_be_bytes(data[..8].try_into().unwrap()),
            bytes: u64::from_be_bytes(data[8..16].try_into().unwrap()),
            left: i128::from_be_bytes(data[16..32].try_into().unwrap()),
            right: i128::from_be_bytes(data[32..48].try_into().unwrap()),
        };
        if !list.valid() {
            return Err(invalid());
        }
        Ok(list)
    }
    pub(crate) fn execute(
        &mut self,
        tx: &WriteTransaction,
        db: usize,
        key: &[u8],
        operation: Access<Read<'_>, Write<'_>>,
    ) -> io::Result<Reply<'static>> {
        // Missing lists still validate numbers, but never read another key's range.
        let start = element_key(db, key, self.left)?;
        let end = element_key(db, key, self.right)?;
        let mut table = tx.open_table(ELEMENTS).map_err(error)?;
        let index = |n: i64| if n < 0 { self.len as i64 + n } else { n };
        match operation {
            Access::Read(Read::Len) => Ok(Integer(self.len as i64)),
            Access::Read(op) => {
                let (start_index, stop) = match op {
                    Read::Len => unreachable!(),
                    Read::Index(raw) => {
                        let Some(n) = integer(raw) else {
                            return Ok(NUMBER);
                        };
                        let n = index(n);
                        if n < 0 || n >= self.len as i64 {
                            return Ok(Null);
                        }
                        (n as usize, n as usize + 1)
                    }
                    Read::Range(a, b) => {
                        let (Some(a), Some(b)) = (integer(a), integer(b)) else {
                            return Ok(NUMBER);
                        };
                        (
                            index(a).max(0) as usize,
                            index(b).saturating_add(1).clamp(0, self.len as i64) as usize,
                        )
                    }
                };
                let count = stop.saturating_sub(start_index);
                let single = matches!(op, Read::Index(_));
                let mut rows = Vec::new();
                if count != 0 {
                    let range = table
                        .range(start.as_slice()..=end.as_slice())
                        .map_err(error)?;
                    let reverse = self.len as usize - stop < start_index;
                    let iter: Box<dyn Iterator<Item = _>> = if reverse {
                        Box::new(range.rev().skip(self.len as usize - stop).take(count))
                    } else {
                        Box::new(range.skip(start_index).take(count))
                    };
                    for row in iter {
                        let (_, value) = row.map_err(error)?;
                        rows.push(Owned(value.value().to_vec()));
                    }
                    if rows.len() != count {
                        return Err(invalid());
                    }
                    if reverse {
                        rows.reverse();
                    }
                }
                Ok(if single {
                    rows.pop().unwrap_or(Null)
                } else {
                    Array(rows)
                })
            }
            Access::Write(Write::Push { front, values }) => {
                // Check the entire request before modifying any records.
                let delta = values.len() as i128;
                if self.len != 0
                    && (if front {
                        self.left.checked_sub(delta)
                    } else {
                        self.right.checked_add(delta)
                    })
                    .is_none()
                {
                    return Ok(Error("ERR list position exhausted"));
                }
                if self
                    .len
                    .checked_add(values.len() as u64)
                    .is_none_or(|n| n > i64::MAX as u64)
                {
                    return Ok(Error("ERR list length exhausted"));
                }
                for value in values {
                    let id = if self.len == 0 {
                        0
                    } else if front {
                        self.left - 1
                    } else {
                        self.right + 1
                    };
                    let id_key = element_key(db, key, id)?;
                    table.insert(id_key.as_slice(), *value).map_err(error)?;
                    if self.len == 0 {
                        self.left = id;
                        self.right = id;
                    } else if front {
                        self.left = id;
                    } else {
                        self.right = id;
                    }
                    self.len += 1;
                    self.bytes = self
                        .bytes
                        .checked_add(value.len() as u64)
                        .ok_or_else(invalid)?;
                }
                Ok(Integer(self.len as i64))
            }
            Access::Write(Write::Pop { front }) => {
                if self.len == 0 {
                    return Ok(Null);
                }
                let id = if front { &start } else { &end };
                let value = table
                    .remove(id.as_slice())
                    .map_err(error)?
                    .ok_or_else(invalid)?
                    .value()
                    .to_vec();
                self.len -= 1;
                self.bytes = self
                    .bytes
                    .checked_sub(value.len() as u64)
                    .ok_or_else(invalid)?;
                if self.len != 0 {
                    let mut remaining = table
                        .range(start.as_slice()..=end.as_slice())
                        .map_err(error)?;
                    let row = if front {
                        remaining.next()
                    } else {
                        remaining.next_back()
                    };
                    let (id, _) = row.ok_or_else(invalid)?.map_err(error)?;
                    if front {
                        self.left = position(id.value())?;
                    } else {
                        self.right = position(id.value())?;
                    }
                }
                Ok(Owned(value))
            }
            Access::Write(Write::Remove { count, value }) => {
                let Some(n) = integer(count) else {
                    return Ok(NUMBER);
                };
                if self.len == 0 {
                    return Ok(Integer(0));
                }
                let limit = if n == 0 { u64::MAX } else { n.unsigned_abs() };
                let range = table
                    .range(start.as_slice()..=end.as_slice())
                    .map_err(error)?;
                let iter: Box<dyn Iterator<Item = _>> = if n < 0 {
                    Box::new(range.rev())
                } else {
                    Box::new(range)
                };
                let mut removed = Vec::new();
                for row in iter {
                    let (id, payload) = row.map_err(error)?;
                    if payload.value() == value {
                        removed.push(id.value().to_vec());
                        if removed.len() as u64 == limit {
                            break;
                        }
                    }
                }
                for id in &removed {
                    let size = table
                        .remove(id.as_slice())
                        .map_err(error)?
                        .ok_or_else(invalid)?
                        .value()
                        .len();
                    self.bytes = self.bytes.checked_sub(size as u64).ok_or_else(invalid)?;
                }
                self.len -= removed.len() as u64;
                if self.len != 0 && !removed.is_empty() {
                    let mut range = table
                        .range(start.as_slice()..=end.as_slice())
                        .map_err(error)?;
                    let (id, _) = range.next().ok_or_else(invalid)?.map_err(error)?;
                    self.left = position(id.value())?;
                    let mut range = table
                        .range(start.as_slice()..=end.as_slice())
                        .map_err(error)?;
                    let (id, _) = range.next_back().ok_or_else(invalid)?.map_err(error)?;
                    self.right = position(id.value())?;
                }
                Ok(Integer(removed.len() as i64))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{resp::Protocol, store::Store};

    #[test]
    fn sparse_ranges_indexes_errors_and_database_isolation_match_memory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse.redb");
        let memory = Store::default();
        let mut disk = Store::open(&path).unwrap();
        for round in 0..3 {
            for protocol in [Protocol::V2, Protocol::V3] {
                let run = |store: &Store| {
                    store
                        .with_commands(true, |c| {
                            let mut wire = Vec::new();
                            for db in [0, 15] {
                                let key = b"q\0\xff";
                                c.execute(db, b"DEL", &[key]);
                                c.execute(
                                    db,
                                    b"RPUSH",
                                    &[key, b"a", b"", b"a", b"\xff", b"a", b"tail"],
                                );
                                c.execute(db, b"LREM", &[key, b"0", b"a"]);
                                for a in [
                                    "-9223372036854775808",
                                    "-9",
                                    "-3",
                                    "-1",
                                    "0",
                                    "1",
                                    "2",
                                    "3",
                                    "99",
                                    "9223372036854775807",
                                    "bad",
                                ] {
                                    c.execute(db, b"LINDEX", &[key, a.as_bytes()])
                                        .encode(protocol, &mut wire)?;
                                    for b in [
                                        "-9223372036854775808",
                                        "-4",
                                        "-1",
                                        "0",
                                        "2",
                                        "99",
                                        "9223372036854775807",
                                        "bad",
                                    ] {
                                        c.execute(
                                            db,
                                            b"LRANGE",
                                            &[key, a.as_bytes(), b.as_bytes()],
                                        )
                                        .encode(protocol, &mut wire)?;
                                    }
                                }
                                for n in ["bad", "-9223372036854775808", "-1", "1", "0"] {
                                    c.execute(db, b"LREM", &[key, n.as_bytes(), b""])
                                        .encode(protocol, &mut wire)?;
                                }
                                c.execute(db, b"LPUSH", &[key, b"left", b"left"]);
                                c.execute(db, b"LREM", &[key, b"-1", b"left"]);
                                c.execute(db, b"LPOP", &[key]).encode(protocol, &mut wire)?;
                                c.execute(db, b"RPOP", &[key]).encode(protocol, &mut wire)?;
                                for target in [key.as_slice(), b"missing", b"string"] {
                                    c.execute(db, b"SET", &[b"string", b"x"]);
                                    for cmd in [b"LINDEX".as_slice(), b"LREM"] {
                                        let args = if cmd == b"LINDEX" {
                                            vec![target, b"bad"]
                                        } else {
                                            vec![target, b"bad", b"x"]
                                        };
                                        c.execute(db, cmd, &args).encode(protocol, &mut wire)?;
                                    }
                                }
                            }
                            Ok(wire)
                        })
                        .unwrap()
                };
                assert_eq!(run(&disk), run(&memory), "round {round}");
            }
            drop(disk);
            disk = Store::open(&path).unwrap();
        }
    }

    #[test]
    fn deletion_replacement_expiry_and_flush_leave_no_orphan_elements() {
        use redb::{ReadableDatabase, ReadableTableMetadata};
        for command in [b"DEL".as_slice(), b"SET", b"PEXPIRE", b"FLUSHDB"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("delete.redb");
            let store = Store::open(&path).unwrap();
            store
                .with_commands(true, |c| {
                    c.execute(0, b"RPUSH", &[b"q", b"a", b"b"]);
                    let args: &[&[u8]] = match command {
                        b"SET" => &[b"q", b"replacement"],
                        b"PEXPIRE" => &[b"q", b"0"],
                        b"FLUSHDB" => &[],
                        _ => &[b"q"],
                    };
                    c.execute(0, command, args);
                    Ok(())
                })
                .unwrap();
            drop(store);
            let db = redb::Database::open(&path).unwrap();
            let read = db.begin_read().unwrap();
            assert!(read.open_table(ELEMENTS).unwrap().is_empty().unwrap());
        }
    }

    #[test]
    fn malformed_metadata_and_exhausted_positions_fail_without_partial_writes() {
        for len in 0..70 {
            assert!(List::decode(&vec![6; len]).is_err());
        }
        let dir = tempfile::tempdir().unwrap();
        let db = redb::Database::create(dir.path().join("limit.redb")).unwrap();
        let tx = db.begin_write().unwrap();
        let mut list = List {
            len: 1,
            bytes: 1,
            left: i128::MIN + 1,
            right: i128::MIN + 1,
        };
        let original = list.clone();
        let reply = list
            .execute(
                &tx,
                0,
                b"q",
                Access::Write(Write::Push {
                    front: true,
                    values: &[b"a", b"b"],
                }),
            )
            .unwrap();
        assert!(reply.is_error());
        assert_eq!(list, original);
        use redb::ReadableTableMetadata;
        assert!(tx.open_table(ELEMENTS).unwrap().is_empty().unwrap());
    }
}

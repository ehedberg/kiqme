use crate::resp::Reply::{self, *};
use std::collections::BTreeMap;

// Field order is unspecified by Redis. A tree keeps replies deterministic and
// preserves arbitrary binary field/value bytes without a separate sort.
#[derive(Clone, Default)]
pub(crate) struct Hash(BTreeMap<Vec<u8>, Vec<u8>>, usize);

pub(crate) fn arity(cmd: &[u8], n: usize) -> Option<bool> {
    Some(match cmd {
        b"HSET" | b"HMSET" => n >= 4,
        b"HSETNX" | b"HINCRBY" => n == 4,
        b"HGET" | b"HEXISTS" => n == 3,
        b"HMGET" | b"HDEL" => n >= 3,
        b"HGETALL" | b"HLEN" | b"HKEYS" | b"HVALS" => n == 2,
        _ => return None,
    })
}

pub(crate) fn arity_error(cmd: &[u8]) -> Reply<'static> {
    Error(match cmd {
        b"HSET" => "ERR wrong number of arguments for 'hset' command",
        b"HMSET" => "ERR wrong number of arguments for 'hmset' command",
        b"HSETNX" => "ERR wrong number of arguments for 'hsetnx' command",
        b"HINCRBY" => "ERR wrong number of arguments for 'hincrby' command",
        b"HGET" => "ERR wrong number of arguments for 'hget' command",
        b"HEXISTS" => "ERR wrong number of arguments for 'hexists' command",
        b"HMGET" => "ERR wrong number of arguments for 'hmget' command",
        b"HDEL" => "ERR wrong number of arguments for 'hdel' command",
        b"HGETALL" => "ERR wrong number of arguments for 'hgetall' command",
        b"HLEN" => "ERR wrong number of arguments for 'hlen' command",
        b"HKEYS" => "ERR wrong number of arguments for 'hkeys' command",
        b"HVALS" => "ERR wrong number of arguments for 'hvals' command",
        _ => unreachable!("hash command validated before dispatch"),
    })
}
pub(crate) fn input_error(cmd: &[u8], a: &[&[u8]]) -> Option<Reply<'static>> {
    if arity(cmd, a.len() + 1) == Some(false)
        || (matches!(cmd, b"HSET" | b"HMSET") && a.len().is_multiple_of(2))
    {
        return Some(arity_error(cmd));
    }
    // Redis parses the increment before looking up the key or checking its type.
    if cmd == b"HINCRBY" && integer(a[2]).is_none() {
        return Some(Error("ERR value is not an integer or out of range"));
    }
    None
}
use crate::command::integer;
impl Hash {
    // Read-only access keeps every mutation behind the byte-accounting helpers.
    pub(crate) fn entries(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.0
    }

    pub(crate) fn insert(&mut self, field: Vec<u8>, value: Vec<u8>) -> Option<Vec<u8>> {
        self.1 += field.len() + value.len();
        let len = field.len();
        let old = self.0.insert(field, value);
        if let Some(old) = &old {
            self.1 -= len + old.len();
        }
        old
    }
    pub(crate) fn remove(&mut self, field: &[u8]) -> Option<Vec<u8>> {
        let value = self.0.remove(field)?;
        self.1 -= field.len() + value.len();
        Some(value)
    }

    pub(crate) fn payload_bytes(&self) -> usize {
        self.1
    }

    pub(crate) fn scan(&self, scan: &crate::scan::Scan<'_>) -> Reply<'static> {
        scan.page(self.0.iter().map(|(k, v)| (k.as_slice(), v)), |k, v| {
            vec![Owned(k.to_vec()), Owned(v.clone())]
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pub(crate) enum Read<'a> {
    Get(&'a [u8]),
    GetMany(&'a [&'a [u8]]),
    All,
    Len,
    Exists(&'a [u8]),
    Keys,
    Values,
}
pub(crate) enum Write<'a> {
    Set { pairs: &'a [&'a [u8]], legacy: bool },
    SetNx(&'a [u8], &'a [u8]),
    Delete(&'a [&'a [u8]]),
    Increment { field: &'a [u8], delta: i64 },
}
pub(crate) fn parse<'a>(
    cmd: &[u8],
    a: &'a [&'a [u8]],
) -> crate::command::Parsed<'a, crate::command::Access<Read<'a>, Write<'a>>> {
    use crate::command::Access;
    arity(cmd, a.len() + 1)?;
    if let Some(error) = input_error(cmd, a) {
        return Some(Err(error));
    }
    let op = match cmd {
        b"HSET" | b"HMSET" => Access::Write(Write::Set {
            pairs: &a[1..],
            legacy: cmd == b"HMSET",
        }),
        b"HSETNX" => Access::Write(Write::SetNx(a[1], a[2])),
        b"HDEL" => Access::Write(Write::Delete(&a[1..])),
        b"HINCRBY" => Access::Write(Write::Increment {
            field: a[1],
            delta: integer(a[2]).unwrap(),
        }),
        b"HGET" => Access::Read(Read::Get(a[1])),
        b"HMGET" => Access::Read(Read::GetMany(&a[1..])),
        b"HGETALL" => Access::Read(Read::All),
        b"HLEN" => Access::Read(Read::Len),
        b"HEXISTS" => Access::Read(Read::Exists(a[1])),
        b"HKEYS" => Access::Read(Read::Keys),
        b"HVALS" => Access::Read(Read::Values),
        _ => unreachable!(),
    };
    Some(Ok((a[0], op)))
}
impl Read<'_> {
    pub(crate) fn execute(self, hash: &Hash) -> Reply<'static> {
        match self {
            Self::Get(field) => hash.0.get(field).cloned().map_or(Null, Owned),
            Self::GetMany(fields) => Array(
                fields
                    .iter()
                    .map(|f| hash.0.get(*f).cloned().map_or(Null, Owned))
                    .collect(),
            ),
            Self::All => Map(hash
                .0
                .iter()
                .map(|(f, v)| (Owned(f.clone()), Owned(v.clone())))
                .collect()),
            Self::Len => Integer(hash.0.len() as i64),
            Self::Exists(field) => Integer(hash.0.contains_key(field) as i64),
            Self::Keys => Array(hash.0.keys().cloned().map(Owned).collect()),
            Self::Values => Array(hash.0.values().cloned().map(Owned).collect()),
        }
    }
}
impl Write<'_> {
    pub(crate) fn execute(self, hash: &mut Hash) -> Reply<'static> {
        match self {
            Self::Set { pairs, legacy } => {
                let mut added = 0;
                for [field, value] in pairs.as_chunks::<2>().0 {
                    added += i64::from(hash.insert(field.to_vec(), value.to_vec()).is_none());
                }
                if legacy { Simple("OK") } else { Integer(added) }
            }
            Self::SetNx(field, value) => {
                if hash.0.contains_key(field) {
                    Integer(0)
                } else {
                    hash.insert(field.to_vec(), value.to_vec());
                    Integer(1)
                }
            }
            Self::Delete(fields) => {
                Integer(fields.iter().filter(|&&f| hash.remove(f).is_some()).count() as i64)
            }
            Self::Increment { field, delta } => {
                let Some(old) = hash.0.get(field).map_or(Some(0), |v| integer(v)) else {
                    return Error("ERR hash value is not an integer");
                };
                let Some(n) = old.checked_add(delta) else {
                    return Error("ERR increment or decrement would overflow");
                };
                hash.insert(field.to_vec(), n.to_string().into_bytes());
                Integer(n)
            }
        }
    }
}

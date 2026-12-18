use crate::resp::Reply::{self, *};
use std::collections::BTreeMap;

// Field order is unspecified by Redis. A tree keeps replies deterministic and
// preserves arbitrary binary field/value bytes without a separate sort.
#[derive(Clone, Default)]
pub(crate) struct Hash(pub(crate) BTreeMap<Vec<u8>, Vec<u8>>);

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
fn integer(b: &[u8]) -> Option<i64> {
    let n = std::str::from_utf8(b).ok()?.parse::<i64>().ok()?;
    (n.to_string().as_bytes() == b).then_some(n)
}
impl Hash {
    pub(crate) fn payload_bytes(&self) -> usize {
        self.0.iter().map(|(k, v)| k.len() + v.len()).sum()
    }

    pub(crate) fn scan(&self, scan: &crate::scan::Scan<'_>) -> Reply<'static> {
        scan.page(self.0.iter().map(|(k, v)| (k.as_slice(), v)), |k, v| {
            vec![Owned(k.to_vec()), Owned(v.clone())]
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    // Command arity and field/value pairing have already been validated.
    pub(crate) fn execute(&mut self, cmd: &[u8], a: &[&[u8]]) -> Reply<'static> {
        match cmd {
            b"HSET" | b"HMSET" => {
                let mut added = 0;
                for [field, value] in a.as_chunks::<2>().0 {
                    added += i64::from(self.0.insert(field.to_vec(), value.to_vec()).is_none());
                }
                if cmd == b"HMSET" {
                    Simple("OK")
                } else {
                    Integer(added)
                }
            }
            b"HSETNX" => {
                use std::collections::btree_map::Entry;
                match self.0.entry(a[0].to_vec()) {
                    Entry::Occupied(_) => Integer(0),
                    Entry::Vacant(e) => {
                        e.insert(a[1].to_vec());
                        Integer(1)
                    }
                }
            }
            b"HGET" => self.0.get(a[0]).cloned().map_or(Null, Owned),
            b"HMGET" => Array(
                a.iter()
                    .map(|f| self.0.get(*f).cloned().map_or(Null, Owned))
                    .collect(),
            ),
            b"HGETALL" => Map(self
                .0
                .iter()
                .map(|(f, v)| (Owned(f.clone()), Owned(v.clone())))
                .collect()),
            b"HDEL" => Integer(a.iter().filter(|&&f| self.0.remove(f).is_some()).count() as i64),
            b"HLEN" => Integer(self.0.len() as i64),
            b"HEXISTS" => Integer(i64::from(self.0.contains_key(a[0]))),
            b"HKEYS" => Array(self.0.keys().cloned().map(Owned).collect()),
            b"HVALS" => Array(self.0.values().cloned().map(Owned).collect()),
            b"HINCRBY" => {
                let Some(delta) = integer(a[1]) else {
                    return Error("ERR value is not an integer or out of range");
                };
                let Some(old) = self.0.get(a[0]).map_or(Some(0), |v| integer(v)) else {
                    return Error("ERR hash value is not an integer");
                };
                let Some(n) = old.checked_add(delta) else {
                    return Error("ERR increment or decrement would overflow");
                };
                self.0.insert(a[0].to_vec(), n.to_string().into_bytes());
                Integer(n)
            }
            _ => unreachable!("hash command validated before dispatch"),
        }
    }
}

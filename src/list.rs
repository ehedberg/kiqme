use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

// Stable positions identify disk records. Only changed elements enter the
// active persistent journal; ordinary lists own their payloads directly.
#[derive(Default)]
pub(crate) struct List(
    pub(crate) VecDeque<(i128, Vec<u8>)>,
    pub(crate) Option<Arc<Mutex<Delta>>>,
);
type Change = (Option<Vec<u8>>, Option<Vec<u8>>);
#[derive(Default)]
pub(crate) struct Delta(pub(crate) BTreeMap<i128, Change>);
impl Delta {
    fn record(&mut self, id: i128, before: Option<&Vec<u8>>, after: Option<&Vec<u8>>) {
        let change = self.0.entry(id).or_insert_with(|| (before.cloned(), None));
        change.1 = after.cloned();
    }
    pub(crate) fn restore(&self, list: List) -> List {
        let mut items: BTreeMap<_, _> = list.0.into_iter().collect();
        for (id, (before, _)) in &self.0 {
            if let Some(value) = before {
                items.insert(*id, value.clone());
            } else {
                items.remove(id);
            }
        }
        List(items.into_iter().collect(), None)
    }
}
impl Clone for List {
    fn clone(&self) -> Self {
        Self(self.0.clone(), None)
    }
}
impl List {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub(crate) fn push_front(&mut self, value: Vec<u8>) {
        let id = self.0.front().map_or(0, |(id, _)| id - 1);
        if let Some(delta) = &self.1 {
            delta.lock().unwrap().record(id, None, Some(&value));
        }
        self.0.push_front((id, value));
    }
    pub(crate) fn push_back(&mut self, value: Vec<u8>) {
        let id = self.0.back().map_or(0, |(id, _)| id + 1);
        if let Some(delta) = &self.1 {
            delta.lock().unwrap().record(id, None, Some(&value));
        }
        self.0.push_back((id, value));
    }
    pub(crate) fn pop_front(&mut self) -> Option<Vec<u8>> {
        self.0.pop_front().map(|(id, value)| {
            if let Some(delta) = &self.1 {
                delta.lock().unwrap().record(id, Some(&value), None);
            }
            value
        })
    }
    pub(crate) fn pop_back(&mut self) -> Option<Vec<u8>> {
        self.0.pop_back().map(|(id, value)| {
            if let Some(delta) = &self.1 {
                delta.lock().unwrap().record(id, Some(&value), None);
            }
            value
        })
    }
    pub(crate) fn get(&self, index: usize) -> Option<&Vec<u8>> {
        self.0.get(index).map(|(_, v)| v)
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.0.iter().map(|(_, v)| v)
    }
    pub(crate) fn retain(&mut self, mut f: impl FnMut(&Vec<u8>) -> bool) {
        self.0.retain(|(id, value)| {
            if f(value) {
                true
            } else {
                if let Some(delta) = &self.1 {
                    delta.lock().unwrap().record(*id, Some(value), None);
                }
                false
            }
        });
    }
    pub(crate) fn reverse(&mut self) {
        self.0.make_contiguous().reverse();
    }
}

pub(crate) enum Read<'a> {
    Len,
    Index(&'a [u8]),
    Range(&'a [u8], &'a [u8]),
}
pub(crate) enum Write<'a> {
    Push { front: bool, values: &'a [&'a [u8]] },
    Pop { front: bool },
    Remove { count: &'a [u8], value: &'a [u8] },
}
pub(crate) fn parse<'a>(
    cmd: &[u8],
    a: &'a [&'a [u8]],
) -> crate::command::Parsed<'a, crate::command::Access<Read<'a>, Write<'a>>> {
    use crate::command::Access::*;
    let op = match (cmd, a.len()) {
        (b"LLEN", 1) => Read(self::Read::Len),
        (b"LINDEX", 2) => Read(self::Read::Index(a[1])),
        (b"LRANGE", 3) => Read(self::Read::Range(a[1], a[2])),
        (b"LPOP" | b"RPOP", 1) => Write(self::Write::Pop {
            front: cmd == b"LPOP",
        }),
        (b"LPUSH" | b"RPUSH", 2..) => Write(self::Write::Push {
            front: cmd == b"LPUSH",
            values: &a[1..],
        }),
        (b"LREM", 3) => Write(self::Write::Remove {
            count: a[1],
            value: a[2],
        }),
        _ => return None,
    };
    Some(Ok((a[0], op)))
}
impl Read<'_> {
    pub(crate) fn execute(self, list: &List) -> crate::resp::Reply<'static> {
        use crate::{
            command::{NUMBER, integer},
            resp::Reply::*,
        };
        let index = |n: i64| if n < 0 { list.len() as i64 + n } else { n };
        match self {
            Self::Len => Integer(list.len() as i64),
            Self::Index(raw) => match integer(raw) {
                Some(n) => list.get(index(n) as usize).cloned().map_or(Null, Owned),
                None => NUMBER,
            },
            Self::Range(start, end) => {
                let (Some(start), Some(end)) = (integer(start), integer(end)) else {
                    return NUMBER;
                };
                let start = index(start).max(0) as usize;
                let stop = index(end).saturating_add(1).clamp(0, list.len() as i64) as usize;
                Array(
                    list.iter()
                        .skip(start)
                        .take(stop.saturating_sub(start))
                        .cloned()
                        .map(Owned)
                        .collect(),
                )
            }
        }
    }
}
impl Write<'_> {
    pub(crate) fn pushes(&self) -> bool {
        matches!(self, Self::Push { .. })
    }
    pub(crate) fn execute(self, list: &mut List) -> crate::resp::Reply<'static> {
        use crate::{
            command::{NUMBER, integer},
            resp::Reply::*,
        };
        match self {
            Self::Push { front, values } => {
                for value in values {
                    if front {
                        list.push_front(value.to_vec());
                    } else {
                        list.push_back(value.to_vec());
                    }
                }
                Integer(list.len() as i64)
            }
            Self::Pop { front } => if front {
                list.pop_front()
            } else {
                list.pop_back()
            }
            .map_or(Null, Owned),
            Self::Remove { count, value } => {
                let Some(n) = integer(count) else {
                    return NUMBER;
                };
                let len = list.len();
                let mut left = if n == 0 { u64::MAX } else { n.unsigned_abs() };
                if n < 0 {
                    list.reverse();
                }
                list.retain(|v| {
                    if left > 0 && v == value {
                        left -= 1;
                        false
                    } else {
                        true
                    }
                });
                if n < 0 {
                    list.reverse();
                }
                Integer((len - list.len()) as i64)
            }
        }
    }
}

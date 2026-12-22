use crate::resp::Reply::{self, *};
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

#[derive(Clone, Copy, PartialEq)]
struct Score(f64);
impl Eq for Score {}
impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Score {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0
            .partial_cmp(&other.0)
            .expect("scores never contain NaN")
    }
}

/// First score per touched member in the write group. None means absent.
#[derive(Default)]
pub(crate) struct Undo(HashMap<Vec<u8>, Option<f64>>);
impl Undo {
    pub(crate) fn restore(&self, set: &mut SortedSet) {
        for (member, old) in &self.0 {
            match old {
                Some(score) => {
                    set.insert(member.clone(), *score);
                }
                None => {
                    set.remove(member);
                }
            }
        }
    }
    pub(crate) fn changes<'a>(
        &'a self,
        set: &'a SortedSet,
    ) -> impl Iterator<Item = (&'a [u8], Option<f64>)> {
        self.0.iter().filter_map(|(m, old)| {
            let new = set.members.get(m.as_slice()).copied();
            (old.map(f64::to_bits) != new.map(f64::to_bits)).then_some((m.as_slice(), new))
        })
    }
}

#[derive(Clone, Default)]
pub(crate) struct SortedSet {
    members: HashMap<Arc<[u8]>, f64>,
    ordered: BTreeSet<(Score, Arc<[u8]>)>,
    bytes: usize,
}
const SYNTAX: Reply = Error("ERR syntax error");
const FLOAT: Reply = Error("ERR value is not a valid float");
const INTEGER: Reply = Error("ERR value is not an integer or out of range");

pub(crate) fn score(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.trim() != s {
        return None;
    }
    let n = match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => f64::INFINITY,
        "-inf" | "-infinity" => f64::NEG_INFINITY,
        _ => {
            let n: f64 = s.parse().ok()?;
            let mantissa = s.split(['e', 'E']).next().unwrap_or(s);
            if !n.is_finite() || (n == 0.0 && mantissa.bytes().any(|b| matches!(b, b'1'..=b'9'))) {
                return None;
            }
            n
        }
    };
    (!n.is_nan()).then_some(n)
}
use crate::command::integer;
fn bound(b: &[u8]) -> Option<(f64, bool)> {
    let exclusive = b.first() == Some(&b'(');
    Some((score(if exclusive { &b[1..] } else { b })?, exclusive))
}
impl SortedSet {
    pub(crate) fn entries(&self) -> &HashMap<Arc<[u8]>, f64> {
        &self.members
    }

    pub(crate) fn insert(&mut self, member: Vec<u8>, score: f64) -> Option<f64> {
        // HashMap::insert keeps the existing key on score updates. Share it
        // with the ordering index even when the member is rescheduled.
        let member = self
            .members
            .get_key_value(member.as_slice())
            .map_or_else(|| Arc::<[u8]>::from(member), |(key, _)| key.clone());
        let old = self.members.insert(member.clone(), score);
        if let Some(old) = old {
            self.ordered.remove(&(Score(old), member.clone()));
        } else {
            self.bytes += member.len() + 8;
        }
        self.ordered.insert((Score(score), member));
        old
    }
    pub(crate) fn remove(&mut self, member: &[u8]) -> Option<f64> {
        let (member, old) = self.members.remove_entry(member)?;
        self.bytes -= member.len() + 8;
        self.ordered.remove(&(Score(old), member));
        Some(old)
    }

    pub(crate) fn payload_bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn scan(&self, scan: &crate::scan::Scan<'_>) -> Reply<'static> {
        scan.page(self.members.iter().map(|(k, v)| (k.as_ref(), v)), |k, v| {
            vec![
                Owned(k.to_vec()),
                Owned(crate::resp::double_string(*v).into_bytes()),
            ]
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    fn select(&self, mode: RangeMode, a: &[&[u8]]) -> Result<Selection, Reply<'static>> {
        let mut byscore = matches!(mode, RangeMode::Score);
        let (mut rev, mut withscores) = (false, false);
        let mut limit = None;
        let mut pos = 2;
        while pos < a.len() {
            if !matches!(mode, RangeMode::Read) {
                return Err(SYNTAX);
            }
            match a[pos].to_ascii_uppercase().as_slice() {
                b"BYSCORE" => byscore = true,
                b"REV" => rev = true,
                b"WITHSCORES" => withscores = true,
                b"LIMIT" if pos + 2 < a.len() => {
                    let (Some(offset), Some(count)) = (integer(a[pos + 1]), integer(a[pos + 2]))
                    else {
                        return Err(INTEGER);
                    };
                    limit = Some((offset, count));
                    pos += 2;
                }
                _ => return Err(SYNTAX),
            }
            pos += 1;
        }
        if limit.is_some() && !byscore {
            return Err(Error(
                "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
            ));
        }
        let iter = self.ordered(rev);
        let rows = if byscore {
            let (Some(mut lo), Some(mut hi)) = (bound(a[0]), bound(a[1])) else {
                return Err(Error("ERR min or max is not a float"));
            };
            if rev {
                std::mem::swap(&mut lo, &mut hi);
            }
            let (offset, count) = limit.unwrap_or((0, -1));
            let below = |n: f64| n < lo.0 || (lo.1 && n == lo.0);
            let above = |n: f64| n > hi.0 || (hi.1 && n == hi.0);
            iter.skip_while(|(_, n)| if rev { above(*n) } else { below(*n) })
                .take_while(|(_, n)| if rev { !below(*n) } else { !above(*n) })
                .skip(offset.max(0) as usize)
                .take(if offset < 0 {
                    0
                } else if count < 0 {
                    usize::MAX
                } else {
                    count as usize
                })
                .map(|(m, n)| (m.to_vec(), n))
                .collect()
        } else {
            let (Some(start), Some(stop)) = (integer(a[0]), integer(a[1])) else {
                return Err(INTEGER);
            };
            let len = self.members.len() as i64;
            let rank = |n: i64| if n < 0 { len + n } else { n };
            let start = rank(start).max(0) as usize;
            let end = rank(stop).saturating_add(1).clamp(0, len) as usize;
            iter.skip(start)
                .take(end.saturating_sub(start))
                .map(|(m, n)| (m.to_vec(), n))
                .collect()
        };
        Ok((rows, withscores))
    }
    fn ordered(&self, reverse: bool) -> impl Iterator<Item = (&[u8], f64)> {
        let mut iter = self.ordered.iter();
        std::iter::from_fn(move || {
            if reverse {
                iter.next_back()
            } else {
                iter.next()
            }
        })
        .map(|(score, member)| (member.as_ref(), score.0))
    }
}

type Selection = (Vec<(Vec<u8>, f64)>, bool);
pub(crate) enum RangeMode {
    Read,
    Rank,
    Score,
}
pub(crate) enum Read<'a> {
    Card,
    Range(&'a [&'a [u8]]),
}
pub(crate) enum Write<'a> {
    Add(&'a [&'a [u8]]),
    Increment {
        delta: f64,
        member: &'a [u8],
    },
    Remove(&'a [&'a [u8]]),
    PopMin(&'a [&'a [u8]]),
    RemoveRange {
        mode: RangeMode,
        args: &'a [&'a [u8]],
    },
}
pub(crate) fn parse<'a>(
    cmd: &[u8],
    a: &'a [&'a [u8]],
) -> crate::command::Parsed<'a, crate::command::Access<Read<'a>, Write<'a>>> {
    use crate::command::Access;
    let error = match cmd {
        b"ZINCRBY" if a.len() != 3 => Some("ERR wrong number of arguments for 'zincrby' command"),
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
    if let Some(error) = error {
        return Some(Err(Error(error)));
    }
    let op = match cmd {
        b"ZCARD" => Access::Read(Read::Card),
        b"ZRANGE" => Access::Read(Read::Range(&a[1..])),
        b"ZADD" => Access::Write(Write::Add(&a[1..])),
        b"ZINCRBY" => match score(a[1]) {
            Some(delta) => Access::Write(Write::Increment {
                delta,
                member: a[2],
            }),
            None => return Some(Err(FLOAT)),
        },
        b"ZREM" => Access::Write(Write::Remove(&a[1..])),
        b"ZPOPMIN" => Access::Write(Write::PopMin(&a[1..])),
        b"ZREMRANGEBYRANK" => Access::Write(Write::RemoveRange {
            mode: RangeMode::Rank,
            args: &a[1..],
        }),
        b"ZREMRANGEBYSCORE" => Access::Write(Write::RemoveRange {
            mode: RangeMode::Score,
            args: &a[1..],
        }),
        _ => return None,
    };
    Some(Ok((a[0], op)))
}
impl Read<'_> {
    pub(crate) fn execute(self, set: &SortedSet) -> Reply<'static> {
        match self {
            Self::Card => Integer(set.members.len() as i64),
            Self::Range(a) => match set.select(RangeMode::Read, a) {
                Err(error) => error,
                Ok((rows, true)) => Scored(rows),
                Ok((rows, false)) => Array(rows.into_iter().map(|(m, _)| Owned(m)).collect()),
            },
        }
    }
}
impl Write<'_> {
    pub(crate) fn execute(
        self,
        set: &mut SortedSet,
        mut undo: Option<&mut Undo>,
    ) -> Reply<'static> {
        let mut remember = |set: &SortedSet, m: &[u8]| {
            if let Some(log) = undo.as_mut() {
                log.0
                    .entry(m.to_vec())
                    .or_insert_with(|| set.members.get(m).copied());
            }
        };
        match self {
            Self::Increment { delta, member } => {
                let result = set.members.get(member).map_or(delta, |old| old + delta);
                if result.is_nan() {
                    return Error("ERR resulting score is not a number (NaN)");
                }
                // Redis normalizes stored zero but preserves the result's sign.
                remember(set, member);
                set.insert(member.to_vec(), if result == 0.0 { 0.0 } else { result });
                Double(result)
            }
            Self::Add(a) => {
                let mut pos = 0;
                let (mut nx, mut xx, mut ch) = (false, false, false);
                while let Some(v) = a.get(pos) {
                    match v.to_ascii_uppercase().as_slice() {
                        b"NX" => nx = true,
                        b"XX" => xx = true,
                        b"CH" => ch = true,
                        _ => break,
                    }
                    pos += 1;
                }
                if nx && xx {
                    return Error("ERR XX and NX options at the same time are not compatible");
                }
                let pairs = &a[pos..];
                if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
                    return SYNTAX;
                }
                // Validate every score before changing any member.
                let Some(scores) = pairs
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|p| score(p[0]))
                    .collect::<Option<Vec<_>>>()
                else {
                    return FLOAT;
                };
                let mut count = 0;
                for (p, n) in pairs.as_chunks::<2>().0.iter().zip(scores) {
                    let old = set.members.get(p[1]).copied();
                    if (nx && old.is_some()) || (xx && old.is_none()) {
                        continue;
                    }
                    count += i64::from(old.is_none() || (ch && old != Some(n)));
                    remember(set, p[1]);
                    set.insert(p[1].to_vec(), if n == 0.0 { 0.0 } else { n });
                }
                Integer(count)
            }
            Self::Remove(a) => Integer(
                a.iter()
                    .filter(|&&m| {
                        remember(set, m);
                        set.remove(m).is_some()
                    })
                    .count() as i64,
            ),
            Self::PopMin(a) => {
                let Some(count) = a
                    .first()
                    .map_or(Some(1), |v| integer(v))
                    .filter(|&n| n >= 0)
                else {
                    return INTEGER;
                };
                let rows = set
                    .ordered(false)
                    .take(count as usize)
                    .map(|(m, n)| (m.to_vec(), n))
                    .collect::<Vec<_>>();
                for (member, _) in &rows {
                    remember(set, member);
                    set.remove(member);
                }
                Scored(rows)
            }
            Self::RemoveRange { mode, args } => {
                let rows = match set.select(mode, args) {
                    Ok((rows, _)) => rows,
                    Err(error) => return error,
                };
                for (member, _) in &rows {
                    remember(set, member);
                    set.remove(member);
                }
                Integer(rows.len() as i64)
            }
        }
    }
}

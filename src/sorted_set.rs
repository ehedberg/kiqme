use crate::resp::Reply::{self, *};
use std::collections::HashMap;

#[derive(Clone, Default)]
pub(crate) struct SortedSet(HashMap<Vec<u8>, f64>, usize);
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
    // Read-only access keeps every mutation behind the byte-accounting helpers.
    pub(crate) fn entries(&self) -> &HashMap<Vec<u8>, f64> {
        &self.0
    }

    pub(crate) fn insert(&mut self, member: Vec<u8>, score: f64) -> Option<f64> {
        let size = member.len() + std::mem::size_of::<f64>();
        let old = self.0.insert(member, score);
        if old.is_none() {
            self.1 += size;
        }
        old
    }
    pub(crate) fn remove(&mut self, member: &[u8]) -> Option<f64> {
        let old = self.0.remove(member)?;
        self.1 -= member.len() + std::mem::size_of::<f64>();
        Some(old)
    }

    pub(crate) fn payload_bytes(&self) -> usize {
        self.1
    }

    pub(crate) fn scan(&self, scan: &crate::scan::Scan<'_>) -> Reply<'static> {
        scan.page(self.0.iter().map(|(k, v)| (k.as_slice(), v)), |k, v| {
            vec![
                Owned(k.to_vec()),
                Owned(crate::resp::double_string(*v).into_bytes()),
            ]
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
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
        let mut rows = self.ordered(rev);
        if byscore {
            let (Some(mut lo), Some(mut hi)) = (bound(a[0]), bound(a[1])) else {
                return Err(Error("ERR min or max is not a float"));
            };
            if rev {
                std::mem::swap(&mut lo, &mut hi);
            }
            rows.retain(|(_, n)| {
                (*n > lo.0 || (!lo.1 && *n == lo.0)) && (*n < hi.0 || (!hi.1 && *n == hi.0))
            });
            if let Some((offset, count)) = limit {
                rows = if offset < 0 {
                    vec![]
                } else {
                    rows.into_iter()
                        .skip(offset as usize)
                        .take(if count < 0 {
                            usize::MAX
                        } else {
                            count as usize
                        })
                        .collect()
                };
            }
        } else {
            let (Some(start), Some(stop)) = (integer(a[0]), integer(a[1])) else {
                return Err(INTEGER);
            };
            let len = rows.len() as i64;
            let rank = |n: i64| if n < 0 { len + n } else { n };
            let start = rank(start).max(0) as usize;
            let end = rank(stop).saturating_add(1).clamp(0, len) as usize;
            rows = rows
                .into_iter()
                .skip(start)
                .take(end.saturating_sub(start))
                .collect();
        }
        Ok((rows, withscores))
    }
    fn ordered(&self, reverse: bool) -> Vec<(Vec<u8>, f64)> {
        let mut rows: Vec<_> = self.0.iter().map(|(m, n)| (m.clone(), *n)).collect();
        rows.sort_unstable_by(|(a, x), (b, y)| x.total_cmp(y).then_with(|| a.cmp(b)));
        if reverse {
            rows.reverse();
        }
        rows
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
            Self::Card => Integer(set.0.len() as i64),
            Self::Range(a) => match set.select(RangeMode::Read, a) {
                Err(error) => error,
                Ok((rows, true)) => Scored(rows),
                Ok((rows, false)) => Array(rows.into_iter().map(|(m, _)| Owned(m)).collect()),
            },
        }
    }
}
impl Write<'_> {
    pub(crate) fn execute(self, set: &mut SortedSet) -> Reply<'static> {
        match self {
            Self::Increment { delta, member } => {
                let result = set.0.get(member).map_or(delta, |old| old + delta);
                if result.is_nan() {
                    return Error("ERR resulting score is not a number (NaN)");
                }
                // Redis normalizes stored zero but preserves the result's sign.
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
                    let old = set.0.get(p[1]).copied();
                    if (nx && old.is_some()) || (xx && old.is_none()) {
                        continue;
                    }
                    count += i64::from(old.is_none() || (ch && old != Some(n)));
                    set.insert(p[1].to_vec(), if n == 0.0 { 0.0 } else { n });
                }
                Integer(count)
            }
            Self::Remove(a) => {
                Integer(a.iter().filter(|&&m| set.remove(m).is_some()).count() as i64)
            }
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
                    .into_iter()
                    .take(count as usize)
                    .collect::<Vec<_>>();
                for (member, _) in &rows {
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
                    set.remove(member);
                }
                Integer(rows.len() as i64)
            }
        }
    }
}

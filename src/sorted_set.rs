use crate::resp::Reply::{self, *};
use std::collections::HashMap;

#[derive(Clone, Default)]
pub(crate) struct SortedSet(pub(crate) HashMap<Vec<u8>, f64>);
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
fn integer(b: &[u8]) -> Option<i64> {
    let n = std::str::from_utf8(b).ok()?.parse::<i64>().ok()?;
    (n.to_string().as_bytes() == b).then_some(n)
}
fn bound(b: &[u8]) -> Option<(f64, bool)> {
    let exclusive = b.first() == Some(&b'(');
    Some((score(if exclusive { &b[1..] } else { b })?, exclusive))
}
impl SortedSet {
    pub(crate) fn payload_bytes(&self) -> usize {
        self.0
            .keys()
            .map(|k| k.len() + std::mem::size_of::<f64>())
            .sum()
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

    pub(crate) fn execute(&mut self, cmd: &[u8], a: &[&[u8]]) -> Reply<'static> {
        match cmd {
            b"ZINCRBY" => {
                let Some(delta) = score(a[0]) else {
                    return FLOAT;
                };
                let result = self.0.get(a[1]).map_or(delta, |old| old + delta);
                if result.is_nan() {
                    return Error("ERR resulting score is not a number (NaN)");
                }
                // Redis normalizes stored zero but preserves the result's sign.
                self.0
                    .insert(a[1].to_vec(), if result == 0.0 { 0.0 } else { result });
                Double(result)
            }
            b"ZADD" => {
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
                    let old = self.0.get(p[1]).copied();
                    if (nx && old.is_some()) || (xx && old.is_none()) {
                        continue;
                    }
                    count += i64::from(old.is_none() || (ch && old != Some(n)));
                    self.0.insert(p[1].to_vec(), if n == 0.0 { 0.0 } else { n });
                }
                Integer(count)
            }
            b"ZCARD" if a.is_empty() => Integer(self.0.len() as i64),
            b"ZREM" if !a.is_empty() => {
                Integer(a.iter().filter(|&&m| self.0.remove(m).is_some()).count() as i64)
            }
            b"ZPOPMIN" if a.len() <= 1 => {
                let Some(count) = a
                    .first()
                    .map_or(Some(1), |v| integer(v))
                    .filter(|&n| n >= 0)
                else {
                    return INTEGER;
                };
                let rows = self
                    .ordered(false)
                    .into_iter()
                    .take(count as usize)
                    .collect::<Vec<_>>();
                for (member, _) in &rows {
                    self.0.remove(member);
                }
                Scored(rows)
            }
            b"ZRANGE" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYSCORE" if a.len() >= 2 => {
                let mut byscore = cmd == b"ZREMRANGEBYSCORE";
                let (mut rev, mut withscores) = (false, false);
                let mut limit = None;
                let mut pos = 2;
                while pos < a.len() {
                    if cmd != b"ZRANGE" {
                        return SYNTAX;
                    }
                    match a[pos].to_ascii_uppercase().as_slice() {
                        b"BYSCORE" => byscore = true,
                        b"REV" => rev = true,
                        b"WITHSCORES" => withscores = true,
                        b"LIMIT" if pos + 2 < a.len() => {
                            let (Some(offset), Some(count)) =
                                (integer(a[pos + 1]), integer(a[pos + 2]))
                            else {
                                return INTEGER;
                            };
                            limit = Some((offset, count));
                            pos += 2;
                        }
                        _ => return SYNTAX,
                    }
                    pos += 1;
                }
                if limit.is_some() && !byscore {
                    return Error(
                        "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
                    );
                }
                let mut rows = self.ordered(rev);
                if byscore {
                    let (Some(mut lo), Some(mut hi)) = (bound(a[0]), bound(a[1])) else {
                        return Error("ERR min or max is not a float");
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
                        return INTEGER;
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
                if cmd != b"ZRANGE" {
                    for (member, _) in &rows {
                        self.0.remove(member);
                    }
                    Integer(rows.len() as i64)
                } else if withscores {
                    Scored(rows)
                } else {
                    Array(rows.into_iter().map(|(m, _)| Owned(m)).collect())
                }
            }
            _ => SYNTAX,
        }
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

use crate::{
    command::{NUMBER, SYNTAX, integer},
    resp::Reply::{self, *},
};
use std::time::{Duration, SystemTime};
pub(crate) fn deadline(now: SystemTime, n: i64, milliseconds: bool) -> Option<SystemTime> {
    let n = n.try_into().ok()?;
    now.checked_add(if milliseconds {
        Duration::from_millis(n)
    } else {
        Duration::from_secs(n)
    })
}
pub(crate) enum Op<'a> {
    Get(&'a [u8]),
    GetMany(&'a [&'a [u8]]),
    SetMany(&'a [&'a [u8]]),
    Set {
        key: &'a [u8],
        value: &'a [u8],
        condition: Option<bool>,
        expires: Option<SystemTime>,
    },
    Increment {
        key: &'a [u8],
        delta: i64,
    },
}
impl<'a> Op<'a> {
    pub(crate) fn parse(
        cmd: &[u8],
        a: &'a [&'a [u8]],
        now: SystemTime,
    ) -> Option<Result<Self, Reply<'static>>> {
        Some(match (cmd, a.len()) {
            (b"GET", 1) => Ok(Self::Get(a[0])),
            (b"MGET", 1..) => Ok(Self::GetMany(a)),
            (b"MSET", 1..) => {
                if !a.len().is_multiple_of(2) {
                    Err(Error("ERR wrong number of arguments for 'mset' command"))
                } else {
                    Ok(Self::SetMany(a))
                }
            }
            (b"INCR", 1) => Ok(Self::Increment {
                key: a[0],
                delta: 1,
            }),
            (b"INCRBY", 2) => integer(a[1])
                .map(|delta| Self::Increment { key: a[0], delta })
                .ok_or(NUMBER),
            (b"SET", 2..) => Self::set(a, now),
            _ => return None,
        })
    }
    fn set(a: &[&'a [u8]], now: SystemTime) -> Result<Self, Reply<'static>> {
        let (mut condition, mut expires) = (None, None);
        let mut opts = a[2..].iter();
        while let Some(o) = opts.next() {
            match o.to_ascii_uppercase().as_slice() {
                b"NX" | b"XX" if condition.is_none() => {
                    condition = Some(o.eq_ignore_ascii_case(b"XX"))
                }
                b"EX" | b"PX" if expires.is_none() => {
                    expires = Some(
                        opts.next()
                            .and_then(|v| integer(v))
                            .filter(|&n| n > 0)
                            .and_then(|n| deadline(now, n, o.eq_ignore_ascii_case(b"PX")))
                            .ok_or(Error("ERR invalid expire time in set"))?,
                    );
                }
                _ => return Err(SYNTAX),
            }
        }
        Ok(Self::Set {
            key: a[0],
            value: a[1],
            condition,
            expires,
        })
    }
}

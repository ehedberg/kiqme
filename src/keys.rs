use crate::{
    command::{NUMBER, SYNTAX, integer},
    resp::Reply::{self, *},
};
pub(crate) enum Condition {
    Nx,
    Xx,
}
pub(crate) enum Op<'a> {
    Delete(&'a [&'a [u8]]),
    Exists(&'a [&'a [u8]]),
    Type(&'a [u8]),
    Ttl {
        key: &'a [u8],
        milliseconds: bool,
    },
    Persist(&'a [u8]),
    Expire {
        key: &'a [u8],
        duration: i64,
        milliseconds: bool,
        condition: Option<Condition>,
    },
}
impl<'a> Op<'a> {
    pub(crate) fn parse(cmd: &[u8], a: &'a [&'a [u8]]) -> Option<Result<Self, Reply<'static>>> {
        let result = match (cmd, a.len()) {
            (b"DEL" | b"UNLINK", 1..) => Ok(Self::Delete(a)),
            (b"EXISTS", 1..) => Ok(Self::Exists(a)),
            (b"TYPE", 1) => Ok(Self::Type(a[0])),
            (b"TTL" | b"PTTL", 1) => Ok(Self::Ttl {
                key: a[0],
                milliseconds: cmd == b"PTTL",
            }),
            (b"PERSIST", 1) => Ok(Self::Persist(a[0])),
            (b"EXPIRE" | b"PEXPIRE", 2..) => Self::expiry(cmd, a),
            _ => return None,
        };
        Some(result)
    }
    fn expiry(cmd: &[u8], a: &[&'a [u8]]) -> Result<Self, Reply<'static>> {
        if a.len() > 3 {
            if a[2..].iter().any(|o| o.eq_ignore_ascii_case(b"NX"))
                && a[2..].iter().any(|o| {
                    [b"XX".as_slice(), b"GT", b"LT"]
                        .iter()
                        .any(|v| o.eq_ignore_ascii_case(v))
                })
            {
                return Err(Error(
                    "ERR NX and XX, GT or LT options at the same time are not compatible",
                ));
            }
            return Err(SYNTAX);
        }
        // Validate even when the key is absent, expired, or the condition fails.
        let condition = match a.get(2) {
            None => None,
            Some(o) if o.eq_ignore_ascii_case(b"NX") => Some(Condition::Nx),
            Some(o) if o.eq_ignore_ascii_case(b"XX") => Some(Condition::Xx),
            Some(option) => {
                return Err(OwnedError(format!(
                    "ERR Unsupported option {}",
                    option.escape_ascii()
                )));
            }
        };
        let duration = integer(a[1]).ok_or(NUMBER)?;
        Ok(Self::Expire {
            key: a[0],
            duration,
            milliseconds: cmd == b"PEXPIRE",
            condition,
        })
    }
}

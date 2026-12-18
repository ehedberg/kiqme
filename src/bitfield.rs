use crate::resp::Reply::{self, *};
const SYNTAX: Reply = Error("ERR syntax error");
const NUMBER: Reply = Error("ERR value is not an integer or out of range");
const OFFSET: Reply = Error("ERR bit offset is not an integer or out of range");
const TYPE: Reply = Error(
    "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.",
);
const MAX_BITS: u64 = 512 * 1024 * 1024 * 8;
#[derive(Clone, Copy)]
enum Overflow {
    Wrap,
    Sat,
    Fail,
}
enum Action {
    Get,
    Set(i64),
    Incr(i64),
}
struct Op {
    offset: usize,
    width: u32,
    signed: bool,
    action: Action,
    overflow: Overflow,
}
pub(crate) struct Bitfield(Vec<Op>);
use crate::command::integer;
impl Bitfield {
    pub(crate) fn parse(a: &[&[u8]], readonly: bool) -> Result<Self, Reply<'static>> {
        let mut ops = vec![];
        let mut p = 0;
        let mut overflow = Overflow::Wrap;
        while p < a.len() {
            let command = a[p].to_ascii_uppercase();
            if command == b"OVERFLOW" && p + 1 < a.len() {
                overflow = match a[p + 1].to_ascii_uppercase().as_slice() {
                    b"WRAP" => Overflow::Wrap,
                    b"SAT" => Overflow::Sat,
                    b"FAIL" => Overflow::Fail,
                    _ => return Err(Error("ERR Invalid OVERFLOW type specified")),
                };
                p += 2;
                continue;
            }
            let get = command == b"GET";
            if !matches!(command.as_slice(), b"GET" | b"SET" | b"INCRBY")
                || p + if get { 3 } else { 4 } > a.len()
            {
                return Err(SYNTAX);
            }
            let ty = a[p + 1];
            let signed = ty.first() == Some(&b'i');
            if !signed && ty.first() != Some(&b'u') {
                return Err(TYPE);
            }
            let width = integer(&ty[1..])
                .filter(|&n| n >= 1 && n <= if signed { 64 } else { 63 })
                .ok_or(TYPE)? as u32;
            let raw = a[p + 2];
            let indexed = raw.first() == Some(&b'#');
            let offset = integer(if indexed { &raw[1..] } else { raw })
                .and_then(|n| u64::try_from(n).ok())
                .and_then(|n| n.checked_mul(if indexed { u64::from(width) } else { 1 }))
                .filter(|n| *n < MAX_BITS)
                .ok_or(OFFSET)? as usize;
            let action = if get {
                Action::Get
            } else {
                let n = integer(a[p + 3]).ok_or(NUMBER)?;
                if command == b"SET" {
                    Action::Set(n)
                } else {
                    Action::Incr(n)
                }
            };
            ops.push(Op {
                offset,
                width,
                signed,
                action,
                overflow,
            });
            p += if get { 3 } else { 4 };
        }
        if readonly && ops.iter().any(|op| !matches!(op.action, Action::Get)) {
            return Err(Error("ERR BITFIELD_RO only supports the GET subcommand"));
        }
        Ok(Self(ops))
    }
    pub(crate) fn writes(&self) -> bool {
        self.0.iter().any(|op| !matches!(op.action, Action::Get))
    }
    pub(crate) fn read(&self, data: &[u8]) -> Reply<'static> {
        debug_assert!(!self.writes());
        Array(
            self.0
                .iter()
                .map(|op| Integer(op.read(data) as i64))
                .collect(),
        )
    }
    pub(crate) fn execute(&self, data: &mut Vec<u8>) -> Reply<'static> {
        // Reserve before executing so allocation failure cannot partially apply a command.
        let required = self
            .0
            .iter()
            .filter(|op| !matches!(op.action, Action::Get))
            .map(|op| (op.offset + op.width as usize).div_ceil(8))
            .max()
            .unwrap_or(0);
        if required > data.len() && data.try_reserve_exact(required - data.len()).is_err() {
            return Error("OOM unable to allocate bitfield string");
        }
        let mut replies = vec![];
        for op in &self.0 {
            let old = op.read(data);
            if matches!(op.action, Action::Get) {
                replies.push(Integer(old as i64));
                continue;
            }
            data.resize(
                data.len().max((op.offset + op.width as usize).div_ceil(8)),
                0,
            );
            let min = if op.signed {
                -(1i128 << (op.width - 1))
            } else {
                0
            };
            let max = if op.signed {
                (1i128 << (op.width - 1)) - 1
            } else {
                (1i128 << op.width) - 1
            };
            let (mut n, is_set) = match op.action {
                Action::Set(n) => (
                    if op.signed {
                        i128::from(n)
                    } else {
                        i128::from(n as u64)
                    },
                    true,
                ),
                Action::Incr(n) => (old + i128::from(n), false),
                Action::Get => unreachable!(),
            };
            // Redis's signed overflow check tests the upper bound first,
            // including its wrapping max-value calculation for SET inputs.
            let high = if is_set && op.signed {
                n > max || (op.width != 64 && (max as i64).wrapping_sub(n as i64) < 0)
            } else {
                n > max
            };
            if high || n < min {
                match op.overflow {
                    Overflow::Fail => {
                        replies.push(Null);
                        continue;
                    }
                    Overflow::Sat => n = if high { max } else { min },
                    Overflow::Wrap => (),
                }
            }
            let raw = n.rem_euclid(1i128 << op.width) as u64;
            for bit in 0..op.width as usize {
                let pos = op.offset + bit;
                let mask = 1u8 << (7 - pos % 8);
                if raw & (1u64 << (op.width as usize - 1 - bit)) != 0 {
                    data[pos / 8] |= mask;
                } else {
                    data[pos / 8] &= !mask;
                }
            }
            let result = if op.signed && raw & (1u64 << (op.width - 1)) != 0 {
                i128::from(raw) - (1i128 << op.width)
            } else {
                i128::from(raw)
            };
            replies.push(Integer(if is_set { old as i64 } else { result as i64 }));
        }
        Array(replies)
    }
}

impl Op {
    fn read(&self, data: &[u8]) -> i128 {
        let mut raw = 0u64;
        for bit in 0..self.width as usize {
            let pos = self.offset + bit;
            raw = (raw << 1)
                | u64::from(
                    data.get(pos / 8)
                        .is_some_and(|v| v & (1 << (7 - pos % 8)) != 0),
                );
        }
        if self.signed && raw & (1u64 << (self.width - 1)) != 0 {
            i128::from(raw) - (1i128 << self.width)
        } else {
            i128::from(raw)
        }
    }
}

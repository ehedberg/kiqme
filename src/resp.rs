use std::{
    io::{self, Write},
    ops::Range,
};

#[derive(Clone, Copy)]
pub struct Limits {
    pub frame_bytes: usize,
    pub arguments: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            frame_bytes: 64 << 20,
            arguments: 65536,
        }
    }
}

#[derive(Default)]
pub struct Decoder {
    pos: usize,
    count: Option<usize>,
    args: Vec<Range<usize>>,
}

pub struct Request<'a> {
    pub args: Vec<&'a [u8]>,
    pub consumed: usize,
}

fn length(input: &[u8], marker: u8) -> Result<Option<(usize, usize)>, &'static str> {
    if input.is_empty() {
        return Ok(None);
    }
    if input[0] != marker {
        return Err("unexpected type");
    }
    let mut n = 0usize;
    for (i, &b) in input.iter().enumerate().skip(1) {
        match b {
            b'0'..=b'9' if i <= 20 => {
                n = n
                    .checked_mul(10)
                    .and_then(|v| v.checked_add((b - b'0') as usize))
                    .ok_or("length overflow")?;
            }
            b'\r' if i > 1 => {
                return match input.get(i + 1) {
                    None => Ok(None),
                    Some(b'\n') => Ok(Some((n, i + 2))),
                    _ => Err("invalid length terminator"),
                };
            }
            _ => return Err("invalid length"),
        }
    }
    Ok(None)
}

impl Decoder {
    /// Append to the same input on None. On success remove exactly consumed bytes.
    /// Discard the decoder after a protocol error.
    pub fn decode<'a>(
        &mut self,
        input: &'a [u8],
        limits: Limits,
    ) -> Result<Option<Request<'a>>, &'static str> {
        let incomplete = || {
            if input.len() >= limits.frame_bytes {
                Err("frame too large")
            } else {
                Ok(None)
            }
        };
        if self.count.is_none() {
            let Some((count, size)) = length(input, b'*')? else {
                return incomplete();
            };
            if count == 0 || count > limits.arguments {
                return Err("invalid argument count");
            }
            if count > limits.frame_bytes.saturating_sub(size) / 6 {
                return Err("frame too large");
            }
            self.count = Some(count);
            self.pos = size;
        }
        while self.args.len() < self.count.unwrap() {
            let rest = input.get(self.pos..).ok_or("shortened input")?;
            let Some((len, header)) = length(rest, b'$')? else {
                return incomplete();
            };
            let start = self.pos + header;
            let end = start
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .filter(|&v| v <= limits.frame_bytes)
                .ok_or("frame too large")?;
            if end > input.len() {
                return incomplete();
            }
            if &input[end - 2..end] != b"\r\n" {
                return Err("invalid bulk terminator");
            }
            self.args.push(start..end - 2);
            self.pos = end;
        }
        let args = self.args.drain(..).map(|range| &input[range]).collect();
        self.count = None;
        Ok(Some(Request {
            args,
            consumed: std::mem::take(&mut self.pos),
        }))
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Protocol {
    #[default]
    V2,
    V3,
}

pub enum Reply<'a> {
    Simple(&'a str),
    Error(&'a str),
    OwnedError(String),
    Bulk(&'a [u8]),
    Owned(Vec<u8>),
    Integer(i64),
    Null,
    NullArray,
    Boolean(bool),
    Double(f64),
    Array(Vec<Self>),
    Scored(Vec<(Vec<u8>, f64)>),
    Set(Vec<Self>),
    Map(Vec<(Self, Self)>),
}

impl Reply<'_> {
    pub(crate) fn is_error(&self) -> bool {
        matches!(self, Self::Error(_) | Self::OwnedError(_))
    }

    pub fn encode(&self, protocol: Protocol, out: &mut Vec<u8>) -> io::Result<()> {
        let v3 = protocol == Protocol::V3;
        match self {
            Self::Simple(s) | Self::Error(s) => {
                if s.contains(['\r', '\n']) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "newline in RESP line",
                    ));
                }
                let prefix = if matches!(self, Self::Error(_)) {
                    '-'
                } else {
                    '+'
                };
                write!(out, "{prefix}{s}\r\n")?;
            }
            Self::OwnedError(s) => Reply::Error(s).encode(protocol, out)?,
            Self::Owned(b) => Reply::Bulk(b).encode(protocol, out)?,
            Self::Bulk(b) => {
                write!(out, "${}\r\n", b.len())?;
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Self::Integer(n) => write!(out, ":{n}\r\n")?,
            Self::Null | Self::NullArray if v3 => out.extend_from_slice(b"_\r\n"),
            Self::Null => out.extend_from_slice(b"$-1\r\n"),
            Self::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Self::Boolean(b) if v3 => out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
            Self::Boolean(b) => write!(out, ":{}\r\n", u8::from(*b))?,
            Self::Double(n) => {
                let s = double_string(*n);
                if v3 {
                    write!(out, ",{s}\r\n")?;
                } else {
                    Reply::Bulk(s.as_bytes()).encode(protocol, out)?;
                }
            }
            Self::Scored(rows) => {
                write!(out, "*{}\r\n", rows.len() * if v3 { 1 } else { 2 })?;
                for (member, score) in rows {
                    if v3 {
                        out.extend_from_slice(b"*2\r\n");
                    }
                    Reply::Bulk(member).encode(protocol, out)?;
                    Reply::Double(*score).encode(protocol, out)?;
                }
            }
            Self::Array(items) | Self::Set(items) => {
                let prefix = if v3 && matches!(self, Self::Set(_)) {
                    '~'
                } else {
                    '*'
                };
                write!(out, "{prefix}{}\r\n", items.len())?;
                for item in items {
                    item.encode(protocol, out)?;
                }
            }
            Self::Map(entries) => {
                if v3 {
                    write!(out, "%{}\r\n", entries.len())?;
                } else {
                    write!(out, "*{}\r\n", entries.len() * 2)?;
                }
                for (key, value) in entries {
                    key.encode(protocol, out)?;
                    value.encode(protocol, out)?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn double_string(n: f64) -> String {
    if n.is_nan() {
        "nan".into()
    } else if n.is_finite() && n != 0.0 && (n.abs() < 1e-6 || n.abs() >= 1e19) {
        let raw = format!("{n:e}");
        let (digits, exponent) = raw.split_once('e').unwrap();
        let exponent: i32 = exponent.parse().unwrap();
        if exponent >= 0 {
            format!("{digits}e+{exponent}")
        } else {
            raw
        }
    } else {
        n.to_string()
    }
}

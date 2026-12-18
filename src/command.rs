//! Family parsers own syntax/validation; the store owns key lifecycle.
use crate::resp::Reply;
pub(crate) enum Access<R, W> {
    Read(R),
    Write(W),
}
pub(crate) type Parsed<'a, T> = Option<Result<(&'a [u8], T), Reply<'static>>>;
pub(crate) fn integer(b: &[u8]) -> Option<i64> {
    let n = std::str::from_utf8(b).ok()?.parse::<i64>().ok()?;
    (n.to_string().as_bytes() == b).then_some(n)
}
pub(crate) const NUMBER: Reply = Reply::Error("ERR value is not an integer or out of range");
pub(crate) const SYNTAX: Reply = Reply::Error("ERR syntax error");

use crate::resp::Reply::{self, *};
use std::{
    collections::{BTreeMap, BTreeSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
};

// Stable hash buckets let scans advance without positional cursors skipping
// surviving members when earlier members are removed. Collisions stay together.
#[derive(Default)]
pub(crate) struct Set {
    buckets: BTreeMap<u64, BTreeSet<Vec<u8>>>,
    len: usize,
}
fn hash(member: &[u8]) -> u64 {
    let mut h = DefaultHasher::new();
    member.hash(&mut h);
    h.finish()
}
impl Set {
    pub(crate) fn len(&self) -> usize {
        self.len
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub(crate) fn insert(&mut self, member: &[u8]) -> bool {
        let added = self
            .buckets
            .entry(hash(member))
            .or_default()
            .insert(member.to_vec());
        self.len += usize::from(added);
        added
    }
    pub(crate) fn contains(&self, member: &[u8]) -> bool {
        self.buckets
            .get(&hash(member))
            .is_some_and(|b| b.contains(member))
    }
    pub(crate) fn remove(&mut self, member: &[u8]) -> bool {
        let hash = hash(member);
        let Some(bucket) = self.buckets.get_mut(&hash) else {
            return false;
        };
        let removed = bucket.remove(member);
        self.len -= usize::from(removed);
        if bucket.is_empty() {
            self.buckets.remove(&hash);
        }
        removed
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.buckets.values().flat_map(|b| b.iter())
    }
    pub(crate) fn scan(&self, scan: &Scan<'_>) -> Reply<'static> {
        let mut buckets = self.buckets.range(scan.cursor..).peekable();
        let (mut examined, mut next) = (0, 0);
        let mut members = Vec::new();
        while let Some((&hash, bucket)) = buckets.next() {
            examined += bucket.len();
            members.extend(
                bucket
                    .iter()
                    .filter(|member| scan.pattern.is_none_or(|p| glob(p, member)))
                    .cloned()
                    .map(Owned),
            );
            if examined >= scan.count {
                if buckets.peek().is_some() {
                    next = hash.checked_add(1).unwrap_or(0);
                }
                break;
            }
        }
        Array(vec![Owned(next.to_string().into_bytes()), Array(members)])
    }
}

pub(crate) struct Scan<'a> {
    cursor: u64,
    count: usize,
    pattern: Option<&'a [u8]>,
}
pub(crate) fn cursor(value: &[u8]) -> Result<u64, Reply<'static>> {
    let parsed = std::str::from_utf8(value).ok().and_then(|s| {
        // Redis accepts a leading sign/ASCII whitespace, but rejects negative
        // nonzero values, trailing bytes and unsigned 64-bit overflow.
        let s = s.trim_start_matches(|c: char| c.is_ascii_whitespace());
        let negative = s.starts_with('-');
        let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let n = digits.parse::<u64>().ok()?;
        (!negative || n == 0).then_some(n)
    });
    parsed.ok_or(Error("ERR invalid cursor"))
}
impl<'a> Scan<'a> {
    // Redis validates options after looking up a live set and checking its type.
    pub(crate) fn parse(cursor: u64, options: &[&'a [u8]]) -> Result<Self, Reply<'static>> {
        let mut scan = Self {
            cursor,
            count: 10,
            pattern: None,
        };
        let (pairs, remainder) = options.as_chunks::<2>();
        for [option, value] in pairs {
            if option.eq_ignore_ascii_case(b"MATCH") {
                scan.pattern = Some(value);
            } else if option.eq_ignore_ascii_case(b"COUNT") {
                let n = std::str::from_utf8(value)
                    .ok()
                    .and_then(|v| v.parse::<i64>().ok())
                    .filter(|n| n.to_string().as_bytes() == *value)
                    .ok_or(Error("ERR value is not an integer or out of range"))?;
                if n <= 0 {
                    return Err(Error("ERR syntax error"));
                }
                scan.count = n as usize;
            } else {
                return Err(Error("ERR syntax error"));
            }
        }
        if !remainder.is_empty() {
            return Err(Error("ERR syntax error"));
        }
        Ok(scan)
    }
    pub(crate) fn empty_reply() -> Reply<'static> {
        Array(vec![Bulk(b"0"), Array(vec![])])
    }
}

// Redis-style byte globbing without recursion or per-input allocation. A star
// retries the remaining pattern at successive byte offsets; classes support
// negation (^), reversed ranges and backslash escapes.
fn glob(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0, 0);
    let mut star = None;
    while t < text.len() {
        if pattern.get(p) == Some(&b'*') {
            while pattern.get(p) == Some(&b'*') {
                p += 1;
            }
            star = Some((p, t));
            if p == pattern.len() {
                return true;
            }
        }
        if let Some((next, true)) = token(pattern, p, text[t]) {
            p = next;
            t += 1;
        } else if let Some((retry, consumed)) = star {
            let consumed = consumed + 1;
            star = Some((retry, consumed));
            p = retry;
            t = consumed;
        } else {
            return false;
        }
    }
    while pattern.get(p) == Some(&b'*') {
        p += 1;
    }
    p == pattern.len()
}
fn token(pattern: &[u8], p: usize, byte: u8) -> Option<(usize, bool)> {
    let &head = pattern.get(p)?;
    if head == b'?' {
        return Some((p + 1, true));
    }
    if head == b'\\' && p + 1 < pattern.len() {
        return Some((p + 2, pattern[p + 1] == byte));
    }
    if head != b'[' {
        return Some((p + 1, head == byte));
    }
    let mut p = p + 1;
    let negate = pattern.get(p) == Some(&b'^');
    p += usize::from(negate);
    let mut matched = false;
    while p < pattern.len() && pattern[p] != b']' {
        if pattern[p] == b'\\' && p + 1 < pattern.len() {
            matched |= pattern[p + 1] == byte;
            p += 2;
        } else if p + 2 < pattern.len() && pattern[p + 1] == b'-' {
            // Redis's case-sensitive range matching compares signed chars.
            let (a, b) = (pattern[p] as i8, pattern[p + 2] as i8);
            matched |= (a.min(b)..=a.max(b)).contains(&(byte as i8));
            p += 3;
        } else {
            matched |= pattern[p] == byte;
            p += 1;
        }
    }
    if pattern.get(p) == Some(&b']') {
        p += 1;
    }
    Some((p, matched != negate))
}

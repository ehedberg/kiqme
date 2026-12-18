use crate::resp::Reply::{self, *};
use crate::scan::{Scan, hash};
use std::collections::{BTreeMap, BTreeSet};

// Stable hash buckets let scans advance without positional cursors skipping
// surviving members when earlier members are removed. Collisions stay together.
#[derive(Clone, Default)]
pub(crate) struct Set {
    buckets: BTreeMap<u64, BTreeSet<Vec<u8>>>,
    len: usize,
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
                    .filter(|member| scan.matches(member))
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

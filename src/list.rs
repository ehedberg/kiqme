use std::collections::VecDeque;

// Stable identities prevent LPUSH/RPOP from renumbering persistent records.
#[derive(Clone, Default)]
pub(crate) struct List(pub(crate) VecDeque<(i128, Vec<u8>)>);
impl List {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub(crate) fn push_front(&mut self, value: Vec<u8>) {
        let id = self.0.front().map_or(0, |(id, _)| id - 1);
        self.0.push_front((id, value));
    }
    pub(crate) fn push_back(&mut self, value: Vec<u8>) {
        let id = self.0.back().map_or(0, |(id, _)| id + 1);
        self.0.push_back((id, value));
    }
    pub(crate) fn pop_front(&mut self) -> Option<Vec<u8>> {
        self.0.pop_front().map(|(_, v)| v)
    }
    pub(crate) fn pop_back(&mut self) -> Option<Vec<u8>> {
        self.0.pop_back().map(|(_, v)| v)
    }
    pub(crate) fn get(&self, index: usize) -> Option<&Vec<u8>> {
        self.0.get(index).map(|(_, v)| v)
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.0.iter().map(|(_, v)| v)
    }
    pub(crate) fn retain(&mut self, mut f: impl FnMut(&Vec<u8>) -> bool) {
        self.0.retain(|(_, v)| f(v));
    }
    pub(crate) fn reverse(&mut self) {
        self.0.make_contiguous().reverse();
    }
}

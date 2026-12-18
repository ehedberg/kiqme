use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

// Stable positions identify disk records. Only changed elements enter the
// active persistent journal; ordinary lists own their payloads directly.
#[derive(Default)]
pub(crate) struct List(
    pub(crate) VecDeque<(i128, Vec<u8>)>,
    pub(crate) Option<Arc<Mutex<Delta>>>,
);
type Change = (Option<Vec<u8>>, Option<Vec<u8>>);
#[derive(Default)]
pub(crate) struct Delta(pub(crate) BTreeMap<i128, Change>);
impl Delta {
    fn record(&mut self, id: i128, before: Option<&Vec<u8>>, after: Option<&Vec<u8>>) {
        let change = self.0.entry(id).or_insert_with(|| (before.cloned(), None));
        change.1 = after.cloned();
    }
    pub(crate) fn restore(&self, list: List) -> List {
        let mut items: BTreeMap<_, _> = list.0.into_iter().collect();
        for (id, (before, _)) in &self.0 {
            if let Some(value) = before {
                items.insert(*id, value.clone());
            } else {
                items.remove(id);
            }
        }
        List(items.into_iter().collect(), None)
    }
}
impl Clone for List {
    fn clone(&self) -> Self {
        Self(self.0.clone(), None)
    }
}
impl List {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub(crate) fn push_front(&mut self, value: Vec<u8>) {
        let id = self.0.front().map_or(0, |(id, _)| id - 1);
        if let Some(delta) = &self.1 {
            delta.lock().unwrap().record(id, None, Some(&value));
        }
        self.0.push_front((id, value));
    }
    pub(crate) fn push_back(&mut self, value: Vec<u8>) {
        let id = self.0.back().map_or(0, |(id, _)| id + 1);
        if let Some(delta) = &self.1 {
            delta.lock().unwrap().record(id, None, Some(&value));
        }
        self.0.push_back((id, value));
    }
    pub(crate) fn pop_front(&mut self) -> Option<Vec<u8>> {
        self.0.pop_front().map(|(id, value)| {
            if let Some(delta) = &self.1 {
                delta.lock().unwrap().record(id, Some(&value), None);
            }
            value
        })
    }
    pub(crate) fn pop_back(&mut self) -> Option<Vec<u8>> {
        self.0.pop_back().map(|(id, value)| {
            if let Some(delta) = &self.1 {
                delta.lock().unwrap().record(id, Some(&value), None);
            }
            value
        })
    }
    pub(crate) fn get(&self, index: usize) -> Option<&Vec<u8>> {
        self.0.get(index).map(|(_, v)| v)
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.0.iter().map(|(_, v)| v)
    }
    pub(crate) fn retain(&mut self, mut f: impl FnMut(&Vec<u8>) -> bool) {
        self.0.retain(|(id, value)| {
            if f(value) {
                true
            } else {
                if let Some(delta) = &self.1 {
                    delta.lock().unwrap().record(*id, Some(value), None);
                }
                false
            }
        });
    }
    pub(crate) fn reverse(&mut self) {
        self.0.make_contiguous().reverse();
    }
}

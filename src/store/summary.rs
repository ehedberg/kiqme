//! Last saved Busy counts are advisory. They never participate in key routing
//! or in the durability boundary for a producer acknowledgement.
use super::*;
use crate::persistence::SUMMARY;
use redb::{ReadableDatabase, ReadableTable};

#[derive(Default)]
pub(super) struct Summary {
    queues: crate::set::Set,
    counts: HashMap<Data, i64>,
}

impl Summary {
    pub(super) fn load(disk: &crate::persistence::Persistence) -> io::Result<[Self; 16]> {
        let mut saved: [Self; 16] = Default::default();
        let tx = disk.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(SUMMARY).map_err(io::Error::other)?;
        for row in table.iter().map_err(io::Error::other)? {
            let (key, value) = row.map_err(io::Error::other)?;
            let invalid = || io::Error::other("invalid Busy summary");
            let [db, kind, name @ ..] = key.value() else {
                return Err(invalid());
            };
            let summary = saved.get_mut(*db as usize).ok_or_else(invalid)?;
            match (*kind, value.value()) {
                (0, []) => {
                    summary.queues.insert(name);
                }
                (1, bytes) => {
                    summary.counts.insert(
                        name.to_vec(),
                        i64::from_le_bytes(bytes.try_into().map_err(|_| invalid())?),
                    );
                }
                _ => return Err(invalid()),
            }
        }
        Ok(saved)
    }
    pub(super) fn scan(&self, args: &[&[u8]]) -> Reply<'static> {
        match crate::scan::Collection::parse(b"SSCAN", args).and_then(|op| op.options()) {
            Ok(scan) => self.queues.scan(&scan),
            Err(error) => error,
        }
    }
    pub(super) fn count(&self, key: &[u8]) -> Reply<'static> {
        Integer(*self.counts.get(key).unwrap_or(&0))
    }
}

impl Store {
    // Called by the one-second maintenance sweep. Release the primary gate
    // before doing any I/O on the companion.
    pub(super) fn checkpoint_summary(&self) -> io::Result<()> {
        let Some(worker) = self.0.companion.get() else {
            return Ok(());
        };
        // Serialize snapshot and maintenance samples through commit. A
        // slower sample must never replace a newer one.
        let _checkpoint = self.0.checkpoint.lock().unwrap();
        if !self.0.summary_dirty.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let mut rows = Vec::new();
        {
            let _gate = self.0.execution.read().unwrap();
            for (db, database) in self.0.databases.iter().enumerate() {
                for (key, entry) in database.keys.lock().unwrap().iter() {
                    let count = match &entry.value {
                        Value::Set(set) if key == b"queues" => {
                            for member in set.iter() {
                                rows.push(([&[db as u8, 0][..], member].concat(), None));
                            }
                            continue;
                        }
                        Value::DiskList(list) if key.starts_with(b"queue:") => list.len as i64,
                        Value::SortedSet(set)
                            if matches!(key.as_slice(), b"schedule" | b"retry" | b"dead") =>
                        {
                            set.entries().len() as i64
                        }
                        _ => continue,
                    };
                    rows.push(([&[db as u8, 1][..], key].concat(), Some(count)));
                }
            }
        }
        let disk = worker.0.persistence.as_ref().unwrap();
        let result = (|| {
            let tx = disk.begin()?;
            tx.delete_table(SUMMARY).map_err(io::Error::other)?;
            {
                let mut table = tx.open_table(SUMMARY).map_err(io::Error::other)?;
                for (key, count) in rows {
                    let bytes = count.map(i64::to_le_bytes);
                    table
                        .insert(
                            key.as_slice(),
                            bytes.as_ref().map_or(&[][..], |v| v.as_slice()),
                        )
                        .map_err(io::Error::other)?;
                }
            }
            disk.finish(tx)
        })();
        if result.is_err() {
            self.0.summary_dirty.store(true, Ordering::Release);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_failure_retries_without_poisoning_worker_or_primary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let route = RecoveryCoordinator::paired(&path, true).unwrap();
        let primary = route
            .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        let worker = primary.0.companion.get().unwrap();
        let disk = worker.0.persistence.as_ref().unwrap();
        let before = disk.commits.load(Ordering::Relaxed);
        primary
            .with_commands(true, |c| {
                assert!(matches!(
                    c.execute(0, b"LPUSH", &[b"queue:q", b"x"]),
                    Integer(1)
                ));
                Ok(())
            })
            .unwrap();
        assert_eq!(disk.commits.load(Ordering::Relaxed), before);
        disk.fail_commit.store(true, Ordering::Relaxed);
        assert!(primary.checkpoint_summary().is_err());
        primary.purge().unwrap();
        assert!(matches!(
            Summary::load(disk).unwrap()[0].count(b"queue:q"),
            Integer(1)
        ));
        disk.fail_commit.store(true, Ordering::Relaxed);
        assert!(
            worker
                .with_commands(true, |c| Ok(c.execute(0, b"INCR", &[b"stat:failed"])))
                .is_err()
        );
        assert!(
            primary
                .prometheus_metrics()
                .contains("kiqme_store_available 0")
        );
        assert!(primary.sample_metrics().is_err());
    }
}

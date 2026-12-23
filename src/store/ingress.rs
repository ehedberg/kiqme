use super::*;
#[cfg(test)]
use crate::resp::Limits;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

const BATCH_COMMANDS: usize = 128;
const BATCH_BYTES: usize = 512 * 1024;
const CLEANUP_FLUSH_BATCHES: usize = 8;
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("kiqme_ingress_v2");
const ID: TableDefinition<u8, u128> = TableDefinition::new("kiqme_ingress_id");
const CURSOR: TableDefinition<u128, u64> = TableDefinition::new("kiqme_ingress_cursor");
pub(crate) struct Ingress {
    journal: RwLock<Option<Arc<redb::Database>>>,
    id: u128,
    startup_tail: u64,
    retired_at_open: u64,
    #[cfg(test)]
    pub(super) pause_close:
        Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl Ingress {
    pub(super) fn active(&self) -> bool {
        self.journal.read().unwrap().is_some()
    }
}
pub(crate) fn count(args: &[&[u8]]) -> Option<i64> {
    let [cmd, key, values @ ..] = args else {
        return None;
    };
    if values.is_empty() {
        return None;
    }
    if (cmd.eq_ignore_ascii_case(b"SADD") && *key == b"queues")
        || (cmd.eq_ignore_ascii_case(b"LPUSH")
            && key.starts_with(b"queue:")
            && !routing::worker_key(key))
    {
        Some(values.len() as i64)
    } else if cmd.eq_ignore_ascii_case(b"ZADD")
        && *key == b"schedule"
        && values.len().is_multiple_of(2)
        && values
            .as_chunks::<2>()
            .0
            .iter()
            .all(|pair| crate::sorted_set::score(pair[0]).is_some_and(f64::is_finite))
    {
        Some((values.len() / 2) as i64)
    } else {
        None
    }
}
fn invalid() -> io::Error {
    io::Error::other("inconsistent ingress journal or primary cursor")
}

fn retired_sequence(log: &impl ReadableTable<u64, &'static [u8]>) -> io::Result<u64> {
    Ok(u64::from_be_bytes(
        log.get(0)
            .map_err(io::Error::other)?
            .ok_or_else(invalid)?
            .value()
            .try_into()
            .map_err(|_| invalid())?,
    ))
}

fn journal_tail(log: &redb::Table<'_, u64, &[u8]>) -> io::Result<u64> {
    let (last, value) = log.last().map_err(io::Error::other)?.ok_or_else(invalid)?;
    let tail = if last.value() == 0 {
        u64::from_be_bytes(value.value().try_into().map_err(|_| invalid())?)
    } else {
        last.value()
    };
    Ok(tail)
}

const JOURNAL_ID: u8 = 0;
const UNVERIFIED_TAIL: u8 = 1;
const PAIRED: u8 = 2;

fn builder() -> redb::Builder {
    let mut builder = redb::Database::builder();
    builder
        .set_cache_size(8 << 20)
        .set_check_integrity_on_open(true);
    builder
}

// Publish a fully initialized journal. A crash during creation must never
// leave an empty file indistinguishable from an unrelated sibling.
fn create_journal(path: &Path) -> io::Result<redb::Database> {
    let temp = tempfile::NamedTempFile::new_in(super::parent_dir(path))?;
    let db = builder()
        .create_with_backend(redb::backends::FileBackend::new(
            temp.as_file().try_clone()?,
        ))
        .map_err(io::Error::other)?;
    let tx = db.begin_write().map_err(io::Error::other)?;
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| io::Error::other("cannot generate journal ID"))?;
    tx.open_table(ID)
        .map_err(io::Error::other)?
        .insert(JOURNAL_ID, u128::from_be_bytes(bytes))
        .map_err(io::Error::other)?;
    tx.open_table(LOG)
        .map_err(io::Error::other)?
        .insert(0, 0u64.to_be_bytes().as_slice())
        .map_err(io::Error::other)?;
    tx.commit().map_err(io::Error::other)?;
    temp.persist_noclobber(path).map_err(|e| e.error)?;
    Ok(db)
}

fn validate_schema(db: &impl ReadableDatabase) -> io::Result<()> {
    let read = db.begin_read().map_err(io::Error::other)?;
    let ids = read.open_table(ID).map_err(io::Error::other)?;
    let log = read.open_table(LOG).map_err(io::Error::other)?;
    if ids.get(JOURNAL_ID).map_err(io::Error::other)?.is_none()
        || log
            .get(0)
            .map_err(io::Error::other)?
            .is_none_or(|v| v.value().len() != 8)
    {
        return Err(invalid());
    }
    Ok(())
}

fn reopen_journal(path: &Path) -> io::Result<redb::Database> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(invalid());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 {
            return Err(invalid());
        }
    }
    match builder().open_read_only_with_backend(redb::backends::FileBackend::new(file.try_clone()?))
    {
        Ok(db) => validate_schema(&db)?,
        Err(redb::DatabaseError::RepairAborted) => {
            // A dirty database cannot be inspected read-only. Let redb
            // repair a private copy before allowing writes to the original.
            let mut copy = tempfile::tempfile_in(parent_dir(path))?;
            let mut source = &file;
            std::io::Seek::rewind(&mut source)?;
            std::io::copy(&mut source, &mut copy)?;
            let repaired = builder()
                .create_with_backend(redb::backends::FileBackend::new(copy))
                .map_err(io::Error::other)?;
            validate_schema(&repaired)?;
        }
        Err(e) => return Err(io::Error::other(e)),
    }
    let db = builder()
        .create_with_backend(redb::backends::FileBackend::new(file.try_clone()?))
        .map_err(io::Error::other)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            file.set_permissions(std::fs::Permissions::from_mode(mode & 0o600))?;
            file.sync_all()?;
        }
    }
    Ok(db)
}

impl Store {
    pub(super) fn loading(path: &Path) -> io::Result<Self> {
        if let Some(store) = Self::existing_journal(path)? {
            return Ok(store);
        }
        Self::prepare_journal(path, create_journal(path)?)
    }

    pub(super) fn existing_journal(path: &Path) -> io::Result<Option<Self>> {
        match path.symlink_metadata() {
            Ok(meta) if meta.is_file() => {
                Self::prepare_journal(path, reopen_journal(path)?).map(Some)
            }
            Ok(_) => Err(invalid()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            #[cfg(unix)]
            Err(e) if e.raw_os_error() == Some(libc::ENAMETOOLONG) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn prepare_journal(path: &Path, journal: redb::Database) -> io::Result<Self> {
        // Keep the original bound across repeated crashes until the primary
        // proves it could have applied only rows that predate admission.
        let tx = journal.begin_write().map_err(io::Error::other)?;
        let (id, retired_at_open, startup_tail) = {
            let mut ids = tx.open_table(ID).map_err(io::Error::other)?;
            let id = ids
                .get(JOURNAL_ID)
                .map_err(io::Error::other)?
                .ok_or_else(invalid)?
                .value();
            let prior = ids
                .get(UNVERIFIED_TAIL)
                .map_err(io::Error::other)?
                .map(|v| v.value());
            let log = tx.open_table(LOG).map_err(io::Error::other)?;
            let base = retired_sequence(&log)?;
            let tail = journal_tail(&log)?;
            let bound = prior.unwrap_or(tail.into());
            if bound < u128::from(base) || bound > u128::from(tail) {
                return Err(invalid());
            }
            ids.insert(UNVERIFIED_TAIL, bound)
                .map_err(io::Error::other)?;
            (id, base, bound as u64)
        };
        tx.commit().map_err(io::Error::other)?;
        sync_parent(path)?;
        Ok(Self(Arc::new(Shared {
            ingress: Some(Ingress {
                journal: RwLock::new(Some(Arc::new(journal))),
                id,
                startup_tail,
                retired_at_open,
                #[cfg(test)]
                pause_close: Mutex::new(None),
            }),
            ..Default::default()
        })))
    }

    pub(crate) fn enqueue_count(args: &[&[u8]]) -> Option<i64> {
        count(args)
    }
    fn validate_cursor(&self, primary: &Store) -> io::Result<()> {
        let ingress = self.0.ingress.as_ref().ok_or_else(invalid)?;
        let cursor = primary.with_commands(false, |c| c.cursor(ingress.id))?;
        // A rejected restore must preserve the original upper bound even
        // when the next retry supplies an entirely different primary.
        if cursor < ingress.retired_at_open {
            return Err(io::Error::other(
                "primary cursor precedes retired journal sequence; check restored files",
            ));
        }
        if cursor > ingress.startup_tail {
            return Err(io::Error::other(
                "primary cursor exceeds pre-admission journal tail; check restored files",
            ));
        }
        let guard = ingress.journal.read().unwrap();
        let journal = guard.as_ref().ok_or_else(invalid)?;
        let tx = journal.begin_write().map_err(io::Error::other)?;
        tx.open_table(ID)
            .map_err(io::Error::other)?
            .remove(UNVERIFIED_TAIL)
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    pub(super) fn recover(
        &self,
        primary: Store,
        publish: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let ingress = self.0.ingress.as_ref().ok_or_else(invalid)?;
        if !primary.is_persistent() {
            return Err(invalid());
        }
        self.validate_cursor(&primary)?;
        let guard = ingress.journal.read().unwrap();
        let journal = guard.as_ref().ok_or_else(invalid)?;
        let mut retired = 0;
        let mut cutover = None;
        loop {
            let tx = journal.begin_read().map_err(io::Error::other)?;
            let log = tx.open_table(LOG).map_err(io::Error::other)?;
            let base = retired_sequence(&log)?;
            let mut batch = Vec::new();
            let mut bytes = 0;
            let mut last = base;
            for row in log
                .range(1..)
                .map_err(io::Error::other)?
                .take(BATCH_COMMANDS)
            {
                let (key, value) = row.map_err(io::Error::other)?;
                let size = value.value().len();
                if !batch.is_empty() && bytes + size > BATCH_BYTES {
                    break;
                }
                last = last.checked_add(1).ok_or_else(invalid)?;
                if key.value() != last {
                    return Err(invalid());
                }
                batch.push(value.value().to_vec());
                bytes += size;
            }
            // An uninterrupted stream can refill even a nearly empty journal
            // during the last primary commit. Once we can see the tail, pause
            // admission and re-read to include any group that won the gate.
            // Waiting writers retry their original input against the primary.
            let at_tail = batch.len() < BATCH_COMMANDS
                && log
                    .last()
                    .map_err(io::Error::other)?
                    .ok_or_else(invalid)?
                    .0
                    .value()
                    == last;
            drop(log);
            drop(tx);
            if at_tail && cutover.is_none() {
                cutover = Some(self.0.execution.write().unwrap());
                continue;
            }
            if batch.is_empty() {
                let finish = journal.begin_write().map_err(io::Error::other)?;
                primary.with_commands(false, |c| {
                    if c.cursor(ingress.id)? == base {
                        Ok(())
                    } else {
                        Err(invalid())
                    }
                })?;
                // Admission also takes this gate before starting a journal
                // transaction. Flush maintenance before exposing the primary.
                finish.commit().map_err(io::Error::other)?;
                // Detach under the admission gate. Pending appends retain
                // only the empty slot and retry on the published primary.
                drop(guard);
                let journal = ingress
                    .journal
                    .write()
                    .unwrap()
                    .take()
                    .ok_or_else(invalid)?;
                publish()?;
                drop(cutover);
                // Close on this blocking recovery thread, outside the gate.
                // The final durable flush already succeeded before publication.
                #[cfg(test)]
                if let Some((started, resume)) = ingress.pause_close.lock().unwrap().take() {
                    started.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                if let Ok(journal) = Arc::try_unwrap(journal)
                    && let Err(error) = journal.close()
                {
                    tracing::warn!(event="journal_close_failed", %error, "could not close retired journal cleanly");
                }
                return Ok(());
            }
            primary.replay(ingress.id, base, &batch)?;
            // Retire only after the primary data and cursor are durable.
            let mut tx = journal.begin_write().map_err(io::Error::other)?;
            // Only garbage collection can be deferred. A crash can resurrect
            // retired rows, never lose an acknowledged append. The durable
            // primary cursor covers them. Every append and cutover flushes
            // cleanup too; bound deferred work even with no producers.
            retired += 1;
            if retired < CLEANUP_FLUSH_BATCHES {
                tx.set_durability(redb::Durability::None)
                    .map_err(io::Error::other)?;
            } else {
                retired = 0;
            }
            {
                let mut log = tx.open_table(LOG).map_err(io::Error::other)?;
                for seq in base + 1..=last {
                    log.remove(seq)
                        .map_err(io::Error::other)?
                        .ok_or_else(invalid)?;
                }
                log.insert(0, last.to_be_bytes().as_slice())
                    .map_err(io::Error::other)?;
            }
            tx.commit().map_err(io::Error::other)?;
        }
    }
    fn replay(&self, id: u128, base: u64, batch: &[Vec<u8>]) -> io::Result<()> {
        self.with_commands(false, |c| {
            let cursor = c.cursor(id)?;
            let end = base.checked_add(batch.len() as u64).ok_or_else(invalid)?;
            if cursor < base {
                return Err(invalid());
            }
            // A crash can leave committed rows in the journal. New appends or
            // different batch limits may put the cursor inside or beyond this batch.
            if cursor >= end {
                return Ok(());
            }
            for record in &batch[(cursor - base) as usize..] {
                companion::replay_record(c, record)?;
            }
            c.with_disk(|tx| {
                tx.open_table(CURSOR)
                    .map_err(io::Error::other)?
                    .insert(id, end)
                    .map_err(io::Error::other)?;
                Ok(())
            })?;
            c.disk_dirty.set(true);
            Ok(())
        })
    }
}
impl Commands<'_> {
    // The writer holds the startup store execution gate until group commit.
    pub(crate) fn append(&self, records: &[Vec<u8>]) -> io::Result<bool> {
        let ingress = self.store.0.ingress.as_ref().unwrap();
        let mut disk = self.disk.borrow_mut();
        if disk.is_none() {
            let guard = ingress.journal.read().unwrap();
            let Some(journal) = guard.as_ref() else {
                return Ok(false);
            };
            *disk = Some(journal.begin_write().map_err(io::Error::other)?);
        }
        let tx = disk.as_ref().unwrap();
        {
            let mut log = tx.open_table(LOG).map_err(io::Error::other)?;
            let mut tail = journal_tail(&log)?;
            for record in records {
                tail = tail.checked_add(1).ok_or_else(invalid)?;
                log.insert(tail, record.as_slice())
                    .map_err(io::Error::other)?;
            }
        }

        self.disk_dirty.set(true);
        Ok(true)
    }

    fn cursor(&self, id: u128) -> io::Result<u64> {
        self.with_disk(|tx| {
            Ok(tx
                .open_table(CURSOR)
                .map_err(io::Error::other)?
                .get(id)
                .map_err(io::Error::other)?
                .map_or(0, |v| v.value()))
        })
    }
}

impl Store {
    // Initialize the companion before exposing a socket. Only the first
    // creation or snapshot restore needs to open the primary here.
    pub(super) fn paired(path: &Path, full: bool) -> io::Result<Self> {
        let mut name = path.as_os_str().to_owned();
        name.push(".ingress");
        let name = Path::new(&name);
        if !name.try_exists()? && path.try_exists()? {
            // Only a completed snapshot can bootstrap a missing companion.
            crate::persistence::Persistence::preflight(path, None)?;
        }
        let mut staging = Self::loading(name)?;
        let shared = Arc::get_mut(&mut staging.0).unwrap();
        let ingress = shared.ingress.as_ref().unwrap();
        let journal = ingress.journal.read().unwrap().as_ref().unwrap().clone();
        let paired = journal
            .begin_read()
            .map_err(io::Error::other)?
            .open_table(ID)
            .map_err(io::Error::other)?
            .get(PAIRED)
            .map_err(io::Error::other)?
            .is_some();
        let mut empty_at_bootstrap = false;
        if !paired {
            let (primary, maps) = crate::persistence::Persistence::open(
                path,
                Self::DEFAULT_CACHE_BYTES,
                OpenMode::Bootstrap,
            )?;
            let (worker, _) = crate::persistence::Persistence::load(journal.clone())?;
            empty_at_bootstrap = maps.iter().all(HashMap::is_empty);
            primary.pair(ingress.id, &worker)?;
            drop(primary);
            crate::persistence::header::install(path, ingress.id)?;
            sync_parent(path)?;
            let tx = worker.begin()?;
            tx.open_table(ID)
                .map_err(io::Error::other)?
                .insert(PAIRED, 1)
                .map_err(io::Error::other)?;
            worker.finish(tx)?;
        } else {
            crate::persistence::Persistence::preflight(path, Some(ingress.id))?;
        }
        let (disk, maps) = crate::persistence::Persistence::load(journal)?;
        let saved = if full {
            summary::Summary::load(&disk)?
        } else {
            Default::default()
        };
        Self::from_disk(
            disk,
            maps,
            Shared {
                ingress: shared.ingress.take(),
                full,
                saved,
                empty_at_bootstrap,
                ..Default::default()
            },
        )
    }
    pub(super) fn primary_mode(&self) -> OpenMode {
        if self.is_persistent() {
            OpenMode::Paired(self.0.ingress.as_ref().unwrap().id)
        } else {
            OpenMode::Standalone
        }
    }
    pub(super) fn attach(&self, worker: Store) -> io::Result<()> {
        if worker.is_persistent() {
            self.0.summary_dirty.store(true, Ordering::Release);
            self.0.companion.set(worker).map_err(|_| invalid())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creation_and_snapshot_restore_resume_before_pair_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        let backup = dir.path().join("snapshot");
        // Simulate interruption immediately after journal publication.
        drop(create_journal(&path.with_extension("ingress")).unwrap());
        {
            let route = RecoveryCoordinator::paired(&path, true).unwrap();
            let store = route
                .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
                .unwrap()
                .recover()
                .unwrap();
            store
                .0
                .companion
                .get()
                .unwrap()
                .with_commands(true, |c| {
                    assert!(matches!(
                        c.execute(0, b"INCR", &[b"stat:processed"]),
                        Integer(1)
                    ));
                    Ok(())
                })
                .unwrap();
            let _status = store.snapshot(&backup).unwrap();
        }
        // Restore made both commits, but the final companion marker was lost.
        drop(RecoveryCoordinator::paired(&backup, true).unwrap());
        {
            let db = reopen_journal(&backup.with_extension("ingress")).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(ID).unwrap().remove(PAIRED).unwrap();
            tx.commit().unwrap();
        }
        let route = RecoveryCoordinator::paired(&backup, true).unwrap();
        route
            .staging()
            .unwrap()
            .with_commands(true, |c| {
                assert!(matches!(c.execute(0,b"GET", &[b"stat:processed"]), Owned(v) if v==b"1"));
                Ok(())
            })
            .unwrap();
        route
            .open_primary(&backup, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
    }

    const FRAME: &[u8] = b"\0*3\r\n$5\r\nLPUSH\r\n$7\r\nqueue:q\r\n$1\r\nx\r\n";

    fn append(store: &Store, n: usize) -> bool {
        store
            .with_commands(true, |c| c.append(&vec![FRAME.to_vec(); n]))
            .unwrap()
    }

    fn assert_len(store: &Store, expected: i64) {
        store
            .with_commands(false, |c| {
                assert!(matches!(c.execute(0,b"LLEN",&[b"queue:q"]), Integer(n) if n==expected));
                Ok(())
            })
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn journal_is_private_on_creation_and_reopen() {
        use std::os::unix::fs::PermissionsExt;
        // Change the umask only in a child, never in the shared test process.
        const CHILD: &str = "KIQME_TEST_JOURNAL_UMASK";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new("sh")
                .args(["-c", r#"umask 022; exec "$@" "#, "sh"])
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::ingress::tests::journal_is_private_on_creation_and_reopen",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal");
        let mode = || path.metadata().unwrap().permissions().mode() & 0o777;
        {
            let journal = Store::loading(&path).unwrap();
            assert_eq!(mode(), 0o600);
            assert!(append(&journal, 1));
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let journal = Store::loading(&path).unwrap();
        assert_eq!(mode(), 0o600);
        let primary = Store::open(dir.path().join("primary")).unwrap();
        journal.recover(primary.clone(), || Ok(())).unwrap();
        assert_len(&primary, 1);
    }

    #[test]
    fn journal_and_replay_share_commit_histogram_and_slow_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        route.set_slow_operation_ms(0);
        let metrics = route.metrics();
        let commits = metrics.phases.with_label_values(&["commit"]);
        assert!(append(&route.staging().unwrap(), 2));
        assert_eq!(commits.get_sample_count(), 1);
        assert_eq!(metrics.commits.get(), 1);
        metrics.phase("gate", Duration::from_secs(1));
        assert_eq!(metrics.slow.get(), 0);
        let primary = route
            .open_primary(dir.path().join("data"), Store::DEFAULT_CACHE_BYTES)
            .unwrap();
        primary.recover().unwrap();
        assert_eq!(commits.get_sample_count(), 2);
        assert_eq!(metrics.commits.get(), 2);
    }

    #[test]
    fn stale_journal_cannot_reuse_sequences_even_across_failed_restarts() {
        check_restore_retries(false);
    }

    #[test]
    fn older_primary_cannot_clear_the_bound_before_a_newer_primary_retries() {
        check_restore_retries(true);
    }

    fn check_restore_retries(try_older_first: bool) {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("primary");
        let journal = dir.path().join("journal");
        let stale = dir.path().join("backup");
        let matched = dir.path().join("matched");
        for count in [1, 2] {
            let route = RecoveryCoordinator::loading(&journal).unwrap();
            assert!(append(&route.staging().unwrap(), count));
            let primary = route
                .open_primary(&data, Store::DEFAULT_CACHE_BYTES)
                .unwrap()
                .recover()
                .unwrap();
            drop(primary);
            drop(route);
            if count == 1 {
                std::fs::copy(&journal, &stale).unwrap();
                std::fs::copy(&data, &matched).unwrap();
            }
        }
        // Primary cursor 3, restored tail 1. Early admissions fill 2 and 3.
        for attempt in 0..2 {
            let route = RecoveryCoordinator::existing(&stale).unwrap().unwrap();
            if attempt == 0 {
                assert!(append(&route.staging().unwrap(), 2));
            }
            // A primary missing the first committed row has cursor zero.
            // It must not erase the bound before a retry with cursor three.
            let older = try_older_first && attempt == 0;
            let path = if older {
                dir.path().join("older")
            } else {
                data.clone()
            };
            let owner = route
                .open_primary(path, Store::DEFAULT_CACHE_BYTES)
                .unwrap();
            assert_len(owner.primary(), if older { 0 } else { 3 });
            let err = owner.recover().err().unwrap();
            let reason = if older {
                "precedes retired journal sequence"
            } else {
                "pre-admission journal tail"
            };
            assert!(err.to_string().contains(reason), "{err}");
            assert!(route.primary().is_none());
        }
        // Neither failed attempt may have retired those acknowledged rows.
        let route = RecoveryCoordinator::existing(&stale).unwrap().unwrap();
        let primary = route
            .open_primary(&matched, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        assert_len(&primary, 3);
    }

    #[test]
    fn reopen_with_new_appends_after_primary_commit_before_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        let journal = dir.path().join("data.ingress");
        {
            let loading = Store::loading(&journal).unwrap();
            assert!(append(&loading, 3));
            let primary = Store::open(&path).unwrap();
            loading.validate_cursor(&primary).unwrap();
            primary
                .replay(
                    loading.0.ingress.as_ref().unwrap().id,
                    0,
                    &[FRAME.to_vec(), FRAME.to_vec(), FRAME.to_vec()],
                )
                .unwrap();
        }
        for expected in [5, 7] {
            let loading = Store::loading(&journal).unwrap();
            assert!(append(&loading, 2));
            let primary = Store::open(&path).unwrap();
            loading.recover(primary.clone(), || Ok(())).unwrap();
            assert!(!append(&loading, 1));
            assert_len(&primary, expected);
        }
    }

    #[test]
    fn failed_primary_commit_keeps_whole_batch_for_retry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        let loading = Store::loading(&dir.path().join("journal")).unwrap();
        assert!(append(&loading, BATCH_COMMANDS + 1));
        let primary = Store::open(&path).unwrap();
        primary
            .0
            .persistence
            .as_ref()
            .unwrap()
            .fail_commit
            .store(true, Ordering::Relaxed);
        assert!(loading.recover(primary, || Ok(())).is_err());
        let primary = Store::open(&path).unwrap();
        assert_len(&primary, 0);
        loading.recover(primary.clone(), || Ok(())).unwrap();
        assert_len(&primary, (BATCH_COMMANDS + 1) as i64);
        assert_eq!(primary.metrics().commits.get(), 2);
    }

    #[tokio::test]
    async fn buffered_pipeline_shares_commit_and_stops_at_select() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        let loading = route.staging().unwrap();
        let (mut client, server) = tokio::io::duplex(4096);
        let frame = &FRAME[1..];
        let select = b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n";
        client
            .write_all(&[frame, frame, select, frame, frame, frame].concat())
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        crate::server::serve_until_shutdown(
            server,
            Limits::default(),
            1,
            route.clone(),
            Default::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let mut replies = Vec::new();
        client.read_to_end(&mut replies).await.unwrap();
        assert_eq!(replies, b":1\r\n:1\r\n+OK\r\n:1\r\n:1\r\n:1\r\n");
        assert_eq!(loading.metrics().commits.get(), 2);
        let primary = Store::open(dir.path().join("primary")).unwrap();
        loading.recover(primary.clone(), || Ok(())).unwrap();
        assert_len(&primary, 2);
        primary
            .with_commands(false, |c| {
                assert!(matches!(c.execute(1, b"LLEN", &[b"queue:q"]), Integer(3)));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn oversized_record_can_replay_alone_between_small_batches() {
        let dir = tempfile::tempdir().unwrap();
        let loading = Store::loading(&dir.path().join("journal")).unwrap();
        let primary = Store::open(dir.path().join("primary")).unwrap();
        let large = format!(
            "\0*3\r\n$5\r\nLPUSH\r\n$7\r\nqueue:q\r\n${BATCH_BYTES}\r\n{}\r\n",
            "a".repeat(BATCH_BYTES)
        )
        .into_bytes();
        loading
            .with_commands(true, |c| c.append(&[FRAME.to_vec(), large, FRAME.to_vec()]))
            .unwrap();
        loading.recover(primary.clone(), || Ok(())).unwrap();
        assert_len(&primary, 3);
        assert_eq!(primary.metrics().commits.get(), 3);
    }

    #[tokio::test]
    async fn concurrent_admissions_share_a_commit_and_group_errors_abort_every_append() {
        let dir = tempfile::tempdir().unwrap();
        let loading = Store::loading(&dir.path().join("journal")).unwrap();
        for abort in [true, false] {
            // Hold the writer until the entire following group has queued.
            let (started, wait) = tokio::sync::oneshot::channel();
            let (resume, paused) = std::sync::mpsc::channel();
            let store = loading.clone();
            let blocker = tokio::spawn(async move {
                store
                    .submit(1, move |_| {
                        started.send(()).unwrap();
                        paused
                            .recv_timeout(Duration::from_secs(10))
                            .map_err(io::Error::other)
                    })
                    .await
            });
            wait.await.unwrap();
            let mut tasks = Vec::new();
            for i in 0..8 {
                let store = loading.clone();
                tasks.push(tokio::spawn(async move {
                    store
                        .submit(FRAME.len(), move |c| {
                            let ok = c.append(&[FRAME.to_vec()])?;
                            if abort && i == 7 {
                                return Err(io::Error::other("abort group"));
                            }
                            Ok(ok)
                        })
                        .await
                }));
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while loading.0.writer.get().unwrap().queued() != 8 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            resume.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            for task in tasks {
                let result = task.await.unwrap();
                if abort {
                    assert!(result.is_err());
                } else {
                    assert!(result.unwrap());
                }
            }
        }
        assert_eq!(loading.metrics().commits.get(), 1);
        let primary = Store::open(dir.path().join("primary")).unwrap();
        loading.recover(primary.clone(), || Ok(())).unwrap();
        assert_len(&primary, 8);
    }
}

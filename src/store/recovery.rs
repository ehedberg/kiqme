//! A connection holds this route, never the journal itself. Publication swaps
//! the route for every socket, including idle clients and blocked consumers.
use super::*;

#[derive(Clone)]
pub struct RecoveryCoordinator(Arc<State>);

/// A single-use right to replay and publish this primary.
/// Only successful recovery returns a writable store.
///
/// ```compile_fail
/// use kiqme::store::{RecoveryOwner, Store};
/// fn unpublished(owner: &RecoveryOwner) -> Store {
///     owner.primary().clone()
/// }
/// ```
pub struct RecoveryOwner {
    route: RecoveryCoordinator,
    primary: Store,
}

struct State {
    claimed: AtomicBool,
    info: Arc<crate::info::Info>,
    staging: Mutex<Option<Store>>,
    primary: OnceLock<(Store, std::time::Instant)>,
    ready: CancellationToken,
}

impl From<Store> for RecoveryCoordinator {
    fn from(primary: Store) -> Self {
        let ready = CancellationToken::new();
        ready.cancel();
        Self(Arc::new(State {
            claimed: AtomicBool::new(true),
            info: primary.0.info.clone(),
            staging: Mutex::new(None),
            primary: OnceLock::from((primary, std::time::Instant::now())),
            ready,
        }))
    }
}

impl RecoveryCoordinator {
    pub fn paired(path: &Path, full: bool) -> io::Result<Self> {
        Store::paired(path, full).map(Self::from_staging)
    }
    pub(crate) fn full_staging(&self) -> Option<Store> {
        self.staging().filter(|store| store.0.full)
    }

    pub fn loading(path: &Path) -> io::Result<Self> {
        Store::loading(path).map(Self::from_staging)
    }

    /// Drain an existing journal without creating one when admission is disabled.
    pub fn existing(path: &Path) -> io::Result<Option<Self>> {
        Ok(Store::existing_journal(path)?.map(Self::from_staging))
    }

    fn from_staging(staging: Store) -> Self {
        Self(Arc::new(State {
            claimed: AtomicBool::new(false),
            info: staging.0.info.clone(),
            staging: Mutex::new(Some(staging)),
            primary: OnceLock::new(),
            ready: CancellationToken::new(),
        }))
    }

    // Share the connection registry from the first accepted byte, even while
    // the primary is still opening and rebuilding its dataset counters.
    pub fn open_primary(
        &self,
        path: impl AsRef<Path>,
        cache_bytes: usize,
    ) -> io::Result<RecoveryOwner> {
        self.open_and_sync(path.as_ref(), cache_bytes, sync_parent)
    }

    fn open_and_sync(
        &self,
        path: &Path,
        cache_bytes: usize,
        sync: impl FnOnce(&Path) -> io::Result<()>,
    ) -> io::Result<RecoveryOwner> {
        // Claim before touching a primary. After any failure, restart from disk.
        if self.0.claimed.swap(true, Ordering::AcqRel) {
            return Err(io::Error::other("recovery already claimed"));
        }
        let staging = self.staging().unwrap();
        let primary = Store::open_with_info(
            path,
            cache_bytes,
            self.0.info.clone(),
            staging.primary_mode(),
        )?;
        primary.attach(staging)?;
        // Repeat on every restart in case a previous directory sync failed.
        // No replay can retire journal rows until this succeeds.
        sync(path)?;
        Ok(RecoveryOwner {
            route: self.clone(),
            primary,
        })
    }

    pub fn set_slow_operation_ms(&self, ms: u64) {
        self.metrics().set_slow_ms(ms);
    }
}

/// Read-only observations. Holding this handle keeps the database open.
///
/// ```compile_fail
/// use kiqme::store::{RecoveryCoordinator, RecoveryOwner};
/// fn bypass(owner: &RecoveryOwner) -> RecoveryCoordinator {
///     owner.diagnostics().into()
/// }
/// ```
pub struct StoreDiagnostics {
    store: Store,
}

impl StoreDiagnostics {
    pub fn prometheus_metrics(&self) -> String {
        self.store.prometheus_metrics()
    }

    /// Read committed list metadata without executing commands or expiring keys.
    /// Blocks until any active write group has committed or rolled back.
    pub fn list_len(&self, db: usize, key: &[u8]) -> io::Result<u64> {
        let shared = &self.store.0;
        let database = shared
            .databases
            .get(db)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "DB index out of range"))?;
        let _gate = shared.execution.read().unwrap();
        let keys = database.keys.lock().unwrap();
        let Some(entry) = keys.get(key).filter(|entry| entry.live(SystemTime::now())) else {
            return Ok(0);
        };
        match &entry.value {
            Value::DiskList(list) => Ok(list.len),
            Value::List(list) => Ok(list.len() as u64),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected a list",
            )),
        }
    }
}

impl Store {
    pub fn diagnostics(&self) -> StoreDiagnostics {
        StoreDiagnostics {
            store: self.clone(),
        }
    }
}

impl RecoveryOwner {
    pub fn diagnostics(&self) -> StoreDiagnostics {
        self.primary.diagnostics()
    }

    #[cfg(test)]
    pub(super) fn primary(&self) -> &Store {
        &self.primary
    }

    pub fn recover(self) -> io::Result<Store> {
        let Self { route, primary } = self;
        let staging = route
            .staging()
            .ok_or_else(|| io::Error::other("already recovered"))?;
        staging.recover(primary.clone(), || {
            route
                .0
                .primary
                .set((primary.clone(), std::time::Instant::now()))
                .map_err(|_| io::Error::other("already recovered"))?;
            route.0.ready.cancel();
            Ok(())
        })?;
        // The database has already been detached from all staging clones.
        route.0.staging.lock().unwrap().take();

        Ok(primary)
    }
}

impl RecoveryCoordinator {
    pub(super) fn staging(&self) -> Option<Store> {
        self.0.staging.lock().unwrap().clone()
    }

    pub(crate) fn primary(&self) -> Option<&Store> {
        self.0.primary.get().map(|(store, _)| store)
    }
    /// Timestamp of publication, before disposal of the startup journal.
    pub fn published_at(&self) -> Option<std::time::Instant> {
        self.0.primary.get().map(|(_, at)| *at)
    }
    pub(crate) fn info(&self) -> &Arc<crate::info::Info> {
        &self.0.info
    }
    pub(crate) fn metrics(&self) -> &crate::telemetry::Metrics {
        &self.0.info.metrics
    }

    pub(crate) async fn append(&self, size: usize, records: Vec<Vec<u8>>) -> io::Result<bool> {
        let Some(staging) = self.staging() else {
            return Ok(false);
        };
        staging.submit(size, move |c| c.append(&records)).await
    }

    pub async fn drain_writer(&self) -> io::Result<()> {
        if let Some(store) = self.staging() {
            store.drain_writer().await?;
        }
        if let Some(store) = self.primary() {
            store.drain_writer().await?;
        }
        Ok(())
    }
}

impl RecoveryCoordinator {
    // Subscribe before checking the queues so a concurrent push cannot be lost.
    pub(crate) async fn brpop(
        &self,
        db: usize,
        args: &[&[u8]],
        shutdown: &CancellationToken,
    ) -> io::Result<Option<Reply<'static>>> {
        let mut observation = crate::telemetry::Brpop::new(self.metrics());
        let result = self.brpop_inner(db, args, shutdown, &mut observation).await;
        observation.completed = !matches!(result, Ok(None));
        result
    }

    async fn brpop_inner(
        &self,
        db: usize,
        args: &[&[u8]],
        shutdown: &CancellationToken,
        observation: &mut crate::telemetry::Brpop<'_>,
    ) -> io::Result<Option<Reply<'static>>> {
        if args.len() < 2 {
            observation.error = true;
            return Ok(Some(SYNTAX));
        }
        let Some(delay) = std::str::from_utf8(args.last().unwrap())
            .ok()
            .and_then(|s| s.parse().ok())
            .and_then(|n| Duration::try_from_secs_f64(n).ok())
        else {
            observation.error = true;
            return Ok(Some(Error("ERR invalid timeout")));
        };
        let Some(end) = tokio::time::Instant::now().checked_add(delay) else {
            observation.error = true;
            return Ok(Some(NUMBER));
        };
        if self.primary().is_none() {
            let _blocking = self.metrics().blocked();
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(None),
                _ = tokio::time::sleep_until(end), if !delay.is_zero() => return Ok(Some(NullArray)),
                _ = self.0.ready.cancelled() => (),
            }
        }
        let active = self.primary().expect("ready after publication");
        loop {
            if shutdown.is_cancelled() {
                return Ok(None);
            }
            let changed = active.0.databases[db].changed.notified();
            let worker_changed = active.0.companion.get().unwrap_or(active).0.databases[db]
                .changed
                .notified();
            let (reply, elapsed) = if active.is_persistent() {
                let args: Vec<_> = args.iter().map(|a| a.to_vec()).collect();
                active
                    .submit(args.iter().map(Vec::len).sum(), move |commands| {
                        let a: Vec<_> = args.iter().map(Vec::as_slice).collect();
                        commands.begin_command();
                        let start = std::time::Instant::now();
                        let mut frame = vec![b"BRPOP".as_slice()];
                        frame.extend_from_slice(&a);
                        let reply = match commands.plan(db, &[&frame], false) {
                            Ok(target) => {
                                commands.routed(target, |c| Ok(c.execute(db, b"BRPOP", &a)))?
                            }
                            Err(error) => error,
                        };
                        Ok((reply, start.elapsed()))
                    })
                    .await?
            } else {
                active.with_commands(false, |commands| {
                    let start = std::time::Instant::now();
                    let reply = commands.execute(db, b"BRPOP", args);
                    Ok((reply, start.elapsed()))
                })?
            };
            observation.elapsed += elapsed;
            if !matches!(reply, NullArray) {
                observation.error = matches!(reply, Error(_) | OwnedError(_));
                return Ok(Some(reply));
            }
            let _blocking = active.metrics().blocked();
            // Cancel only the empty-queue wait. A submitted pop can already
            // have removed a job and must deliver its reply.
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(None),
                _ = changed => (),
                _ = worker_changed => (),
                _ = tokio::time::sleep_until(end), if !delay.is_zero() => return Ok(Some(NullArray)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn racing_clones_can_open_only_one_primary() {
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        let start = Arc::new(std::sync::Barrier::new(2));
        let paths = [dir.path().join("one"), dir.path().join("two")];
        let tasks = paths.clone().map(|path| {
            let route = route.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                start.wait();
                route.open_primary(path, Store::DEFAULT_CACHE_BYTES)
            })
        });
        let owners = tasks
            .into_iter()
            .filter_map(|task| task.join().unwrap().ok())
            .collect::<Vec<_>>();
        assert_eq!(owners.len(), 1);
        assert_eq!(paths.iter().filter(|p| p.exists()).count(), 1);
        owners.into_iter().next().unwrap().recover().unwrap();
        let other = dir.path().join("third");
        assert!(
            route
                .open_primary(&other, Store::DEFAULT_CACHE_BYTES)
                .is_err()
        );
        assert!(!other.exists());
    }

    #[tokio::test]
    async fn primary_directory_sync_failure_preserves_acknowledged_rows_for_restart() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("journal");
        let data = dir.path().join("primary");
        {
            let route = RecoveryCoordinator::loading(&journal).unwrap();
            let record = b"\0*3\r\n$5\r\nLPUSH\r\n$7\r\nqueue:q\r\n$1\r\nx\r\n";
            assert!(
                route
                    .append(record.len(), vec![record.to_vec()])
                    .await
                    .unwrap()
            );
            let result = route.open_and_sync(&data, Store::DEFAULT_CACHE_BYTES, |path| {
                assert_eq!(path, data);
                assert!(path.is_file());
                Err(io::Error::other("injected directory sync failure"))
            });
            assert_eq!(
                result.err().unwrap().to_string(),
                "injected directory sync failure"
            );
            assert!(route.primary().is_none());
        }
        let route = RecoveryCoordinator::loading(&journal).unwrap();
        let primary = route
            .open_primary(&data, Store::DEFAULT_CACHE_BYTES)
            .unwrap();
        let primary = primary.recover().unwrap();
        primary
            .with_commands(false, |c| {
                assert!(matches!(c.execute(0, b"LLEN", &[b"queue:q"]), Integer(1)));
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn setup_and_authentication_do_not_wait_for_the_journal_gate() {
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        let staging = route.staging().unwrap();
        let (locked, wait) = tokio::sync::oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let holder = tokio::task::spawn_blocking(move || {
            let _gate = staging.0.execution.write().unwrap();
            locked.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(5))
        });
        wait.await.unwrap();
        let (mut client, server) = tokio::io::duplex(1024);
        let password = format!("{:016x}", getrandom::u64().unwrap());
        let auth = crate::server::Authentication::new("default", password.as_bytes());
        let task = tokio::spawn(crate::server::serve_until_shutdown(
            server,
            Default::default(),
            1,
            route.clone(),
            Arc::new(auth),
            Default::default(),
        ));
        let requests = format!(
            "*3\r\n$5\r\nLPUSH\r\n$7\r\nqueue:q\r\n$1\r\nx\r\n\
             *2\r\n$4\r\nAUTH\r\n${}\r\n{password}\r\n\
             *2\r\n$6\r\nSELECT\r\n$1\r\n2\r\n\
             *4\r\n$6\r\nCLIENT\r\n$7\r\nSETINFO\r\n$8\r\nLIB-NAME\r\n$1\r\nx\r\n\
             *2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n\
             *1\r\n$4\r\nPING\r\n",
            password.len()
        );
        client.write_all(requests.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let mut replies = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut replies))
            .await
            .unwrap()
            .unwrap();
        assert!(replies.starts_with(b"-NOAUTH Authentication required.\r\n+OK\r\n+OK\r\n+OK\r\n%"));
        assert!(replies.ends_with(b"+PONG\r\n"));
        release.send(()).unwrap();
        holder.await.unwrap().unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(route.metrics().commits.get(), 0);
    }
}

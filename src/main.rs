mod config;
use config::Config;
use kiqme::{
    resp::Limits,
    server::{Authentication, serve_until_shutdown},
    store::{RecoveryCoordinator, Store},
};
use std::{env, io, sync::Arc};

use std::time::Duration;
use tokio::net::TcpListener;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("kiqme: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}
async fn run() -> io::Result<std::process::ExitCode> {
    let Some((config, filter)) = Config::load(env::args().skip(1), |key| env::var_os(key))? else {
        return Ok(std::process::ExitCode::SUCCESS);
    };
    let shutdown_seconds = config.shutdown_timeout;
    let (writer, guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(1024)
        .lossy(true)
        .finish(io::stderr());
    let dropped_logs = writer.error_counter();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer)
        .with_ansi(false);
    if config.log_format == "json" {
        subscriber.json().try_init()
    } else {
        subscriber.try_init()
    }
    .map_err(io::Error::other)?;
    let _guard = guard;
    let shutdown = CancellationToken::new();
    let server = run_server(config, shutdown.clone(), dropped_logs);
    tokio::pin!(server);
    let result = tokio::select! {
        biased;
        signal = shutdown_signal(shutdown_seconds) => {
            signal?;
            tracing::info!(event="shutdown_started", shutdown_seconds, "draining kiqme");
            shutdown.cancel();
            server.await
        }
        result = &mut server => result,
    };
    Ok(match result {
        Ok(()) => {
            tracing::info!(event = "shutdown_complete", "kiqme stopped");
            std::process::ExitCode::SUCCESS
        }
        Err(error) => {
            tracing::error!(event = "server_failed", error = %error, error_kind = ?error.kind(), "kiqme stopped with an error");
            std::process::ExitCode::FAILURE
        }
    })
}

// The deadline covers blocked workers, database close and runtime teardown.
fn enforce_deadline(seconds: u32) -> ! {
    std::thread::sleep(Duration::from_secs(seconds.into()));
    tracing::error!(
        event = "shutdown_timeout",
        "forcing exit after shutdown deadline"
    );
    std::process::exit(1);
}

#[cfg(unix)]
async fn shutdown_signal(seconds: u32) -> io::Result<()> {
    use signal_hook::{
        consts::{SIGINT, SIGTERM},
        iterator::Signals,
    };

    // Register before storage recovery. Neither signal delivery nor the deadline
    // may depend on an available Tokio worker.
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let (notify, received) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("kiqme-shutdown".into())
        .spawn(move || {
            if signals.forever().next().is_some() && notify.send(()).is_ok() {
                enforce_deadline(seconds);
            }
        })?;
    received.await.map_err(io::Error::other)
}

#[cfg(not(unix))]
async fn shutdown_signal(seconds: u32) -> io::Result<()> {
    tokio::signal::ctrl_c().await?;
    std::thread::spawn(move || enforce_deadline(seconds));
    Ok(())
}

async fn run_server(
    mut config: Config,
    shutdown: CancellationToken,
    dropped_logs: tracing_appender::non_blocking::ErrorCounter,
) -> io::Result<()> {
    let auth = match config.requirepass.take().filter(|p| !p.is_empty()) {
        Some(password) => Authentication::new(
            std::mem::take(&mut config.username).into_bytes(),
            password.into_bytes(),
        ),
        None => Authentication::default(),
    };
    let deadline = config.shutdown_timeout;
    let mut admission = Admission {
        route: None,
        fatal: CancellationToken::new(),
        tasks: TaskTracker::new(),
        shutdown,
        connections: Arc::new(tokio::sync::Semaphore::new(config.max_connections)),
        auth: Arc::new(auth),
        limits: Limits {
            frame_bytes: config.max_frame,
            arguments: config.max_args,
        },
    };
    let result = admission.run(config, dropped_logs).await;
    admission.finish_process(result, deadline).await
}

struct Admission {
    fatal: CancellationToken,
    route: Option<RecoveryCoordinator>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
    connections: Arc<tokio::sync::Semaphore>,
    auth: Arc<Authentication>,
    limits: Limits,
}
impl Admission {
    async fn run(
        &mut self,
        config: Config,
        dropped_logs: tracing_appender::non_blocking::ErrorCounter,
    ) -> io::Result<()> {
        let Config {
            data,
            #[cfg(unix)]
            snapshot_dir,
            cache_bytes,
            max_connections,
            bind: addr,
            metrics_bind: metrics_addr,
            slow_operation_ms: slow_ms,
            ..
        } = config;
        let limits = self.limits;
        // Subscribe before recovery so a request during integrity checks stays pending.
        #[cfg(unix)]
        let snapshots = if let Some(dir) = snapshot_dir {
            use tokio::signal::unix::{SignalKind, signal};
            let requests = signal(SignalKind::user_defined1())?;
            std::fs::create_dir_all(&dir)?;
            Some((dir, requests))
        } else {
            None
        };
        let startup = std::time::Instant::now();
        tracing::info!(
            event = "starting",
            version = env!("CARGO_PKG_VERSION"),
            persistent = data.is_some(),
            "starting kiqme"
        );
        // Reserve optional endpoints before admitting any producer.
        let metrics_listener = match metrics_addr {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let mut next_id = 0;
        let early_addr = config.enqueue_recovery.then_some(addr.as_str());
        let (store, early) = self
            .open_store(data, cache_bytes, early_addr, &mut next_id, slow_ms)
            .await?;
        let tasks = &self.tasks;
        let shutdown = &self.shutdown;
        if shutdown.is_cancelled() {
            return Ok(());
        }
        #[cfg(unix)]
        if let Some((dir, mut requests)) = snapshots {
            use kiqme::store::SnapshotStatus;
            let source = store.clone();
            let stop = shutdown.clone();
            tasks.spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        request = requests.recv() => if request.is_none() { break; },
                    }
                    let store = source.clone();
                    let stamp = std::time::UNIX_EPOCH
                        .elapsed()
                        .unwrap_or_default()
                        .as_nanos();
                    let path = dir.join(format!("kiqme-{stamp}.redb"));
                    let dest = path.clone();
                    match tokio::task::spawn_blocking(move || store.snapshot(dest))
                        .await
                        .map_err(io::Error::other)
                        .and_then(|r| r)
                    {
                        Ok(SnapshotStatus::DirectorySyncFailed(error)) => {
                            tracing::warn!(event="snapshot_published_unsynced", path=%path.display(), %error, "snapshot published but directory sync failed")
                        }
                        Ok(SnapshotStatus::Synced) => {
                            tracing::info!(event="snapshot_complete", path=%path.display(), "snapshot saved")
                        }
                        Err(error) => {
                            tracing::error!(event="snapshot_failed", path=%path.display(), %error, "snapshot failed")
                        }
                    }
                }
            });
        }
        store.set_slow_operation_ms(slow_ms);
        let listener = match early {
            Some(listener) => listener,
            None => TcpListener::bind(addr).await?,
        };
        if let Some(metrics_listener) = metrics_listener {
            tracing::info!(event = "metrics_listening", address = %metrics_listener.local_addr()?, "Prometheus metrics listening");
            let metrics_store = store.clone();
            let stop = shutdown.clone();
            tasks.spawn(async move {
                if let Err(error) = kiqme::monitoring::serve_until_shutdown(metrics_listener, metrics_store, stop).await {
                    tracing::error!(event = "metrics_listener_failed", error_kind = ?error.kind(), "metrics listener stopped");
                }
            });
            let sampler = store.clone();
            let stop = shutdown.clone();
            tasks.spawn(async move {
                loop {
                    let sampler = sampler.clone();
                    match tokio::task::spawn_blocking(move || sampler.sample_metrics()).await {
                        Ok(Ok(())) => (),
                        _ => {
                            tracing::error!(
                                event = "metrics_sampling_failed",
                                "keyspace sampling stopped"
                            );
                            break;
                        }
                    }
                    tokio::select! {
                        _ = stop.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(15)) => (),
                    }
                }
            });
        }
        tracing::info!(event = "listening", address = %listener.local_addr()?, persistent = store.is_persistent(), cache_bytes, max_connections, max_frame_bytes = limits.frame_bytes, max_arguments = limits.arguments, slow_operation_ms = slow_ms, startup_ms = startup.elapsed().as_secs_f64() * 1000., "kiqme ready");
        let cleaner = store.clone();
        let stop = shutdown.clone();
        tasks.spawn(async move {
            let mut failed = false;
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => (),
                }
                cleaner.set_dropped_logs(dropped_logs.dropped_lines());
                let cleaner = cleaner.clone();
                match tokio::task::spawn_blocking(move || cleaner.purge()).await {
                    Ok(Ok(())) => failed = false,
                    _ if !failed => {
                        tracing::error!(event = "expiry_sweep_failed", "expiry sweep failed");
                        failed = true;
                    }
                    _ => (),
                }
            }
        });
        let route = self.route.get_or_insert_with(|| store.into()).clone();
        self.accept(&listener, &route, &mut next_id).await
    }

    async fn open_store(
        &mut self,
        data: Option<String>,
        cache_bytes: usize,
        early_addr: Option<&str>,
        next_id: &mut i64,
        slow_ms: u64,
    ) -> io::Result<(Store, Option<TcpListener>)> {
        let Some(path) = data else {
            return Ok((Store::default(), None));
        };
        let journal = format!("{path}.ingress");
        // Drain a genuine journal left by a crash even with admission disabled.
        let create = early_addr.is_some();
        let coordinator = tokio::task::spawn_blocking(move || {
            let journal = std::path::Path::new(&journal);
            if create {
                RecoveryCoordinator::loading(journal).map(Some)
            } else {
                RecoveryCoordinator::existing(journal)
            }
        })
        .await
        .map_err(io::Error::other)??;
        let Some(coordinator) = coordinator else {
            let store =
                tokio::task::spawn_blocking(move || Store::open_with_cache(path, cache_bytes))
                    .await
                    .map_err(io::Error::other)??;
            return Ok((store, None));
        };
        coordinator.set_slow_operation_ms(slow_ms);
        self.route = Some(coordinator.clone());
        let listener = if let Some(addr) = early_addr {
            let listener = TcpListener::bind(addr).await?;
            tracing::info!(event="enqueue_recovery", address=%listener.local_addr()?, "accepting enqueues during recovery");
            Some(listener)
        } else {
            None
        };
        let source = coordinator.clone();
        let mut recovery = self
            .tasks
            .spawn_blocking(move || source.open_primary(path, cache_bytes)?.recover());
        let result = if let Some(socket) = &listener {
            tokio::select! {
                result = &mut recovery => result,
                accepted = self.accept(socket, &coordinator, next_id) => {
                    accepted?;
                    recovery.await
                }
            }
        } else {
            recovery.await
        };
        Ok((result.map_err(io::Error::other)??, listener))
    }

    // Only for the process exit path. A detached blocking recovery can keep
    // Tokio alive even after an async timeout or after main returns.
    async fn finish_process(&self, result: io::Result<()>, seconds: u32) -> io::Result<()> {
        if result.is_err() {
            std::thread::spawn(move || enforce_deadline(seconds));
        }
        self.finish(result).await
    }

    async fn finish(&self, result: io::Result<()>) -> io::Result<()> {
        self.shutdown.cancel();
        self.tasks.close();
        let drain = async {
            self.tasks.wait().await;
            if let Some(route) = &self.route {
                route.drain_writer().await?;
            }
            Ok(())
        };
        if let Err(error) = result {
            self.fatal.cancel();
            tracing::error!(event="admission_failed",%error,"stopping admission after server failure");
            if let Err(cause) = drain.await {
                tracing::error!(event="failure_drain_error",%cause,"failed to drain writer");
            }
            return Err(error);
        }
        drain.await
    }

    fn spawn_client(
        &self,
        stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
        permit: tokio::sync::OwnedSemaphorePermit,
        id: i64,
        route: RecoveryCoordinator,
    ) {
        let stop = self.shutdown.clone();
        let fatal = self.fatal.clone();
        let auth = self.auth.clone();
        let limits = self.limits;
        self.tasks.spawn(async move {
            let _permit = permit;
            tokio::select! {
                biased;
                _ = fatal.cancelled() => (),
                result = serve_until_shutdown(stream, limits, id, route, auth, stop) => {
                    if let Err(error) = result {
                        tracing::debug!(event="connection_closed",connection_id=id,error_kind=?error.kind(),"connection ended with I/O error");
                    }
                }
            }
        });
    }

    async fn accept(
        &self,
        listener: &TcpListener,
        store: &RecoveryCoordinator,
        next_id: &mut i64,
    ) -> io::Result<()> {
        let shutdown = &self.shutdown;
        let connections = &self.connections;
        loop {
            // Acquire before accept: idle sockets cannot create unlimited tasks or
            // request/transaction buffers while the writer is backpressured.
            let (permit, stream) = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                result = async {
                    let permit = connections.clone().acquire_owned().await.map_err(io::Error::other)?;
                    let (stream, _) = listener.accept().await?;
                    Ok::<_, io::Error>((permit, stream))
                } => result?,
            };
            *next_id += 1;
            let id = *next_id;
            stream.set_nodelay(true)?;
            self.spawn_client(stream, permit, id, store.clone());
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn shutdown_deadline_survives_a_blocked_runtime() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // Isolate the real process watchdog from the test harness.
    const CHILD: &str = "KIQME_TEST_DEADLINE_CHILD";
    if env::var_os(CHILD).is_none() {
        let start = std::time::Instant::now();
        let status = std::process::Command::new(env::current_exe().unwrap())
            .args(["--exact", "shutdown_deadline_survives_a_blocked_runtime"])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(1));
        assert!(start.elapsed() >= Duration::from_secs(1));
        return;
    }

    // A one-byte duplex buffer cannot hold PONG, regardless of TCP tuning.
    let (mut client, server) = tokio::io::duplex(1);
    let task = tokio::spawn(kiqme::server::serve(
        server,
        Default::default(),
        1,
        Default::default(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
        assert_eq!(client.read_u8().await.unwrap(), b'+');
    })
    .await
    .unwrap();
    assert!(!task.is_finished());
    tokio::select! {
        biased;
        _ = shutdown_signal(1) => panic!("unexpected early signal"),
        _ = async {
            signal_hook::low_level::raise(signal_hook::consts::SIGTERM).unwrap();
            // Stall the sole Tokio thread so it cannot poll the signal future.
            std::thread::sleep(Duration::from_secs(5));
        } => panic!("shutdown deadline missed"),
    }
}

#[cfg(test)]
#[tokio::test]
async fn recovery_failure_aborts_stalled_reply_and_joins_client() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
    let admission = test_admission(Some(route.clone()));
    let (mut client, server) = tokio::io::duplex(1);
    let permit = admission.connections.clone().acquire_owned().await.unwrap();
    admission.spawn_client(server, permit, 1, route);
    client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    assert_eq!(client.read_u8().await.unwrap(), b'+');
    let failure = Err(io::Error::other("primary failed"));
    let result = tokio::time::timeout(Duration::from_secs(2), admission.finish(failure))
        .await
        .unwrap();
    assert_eq!(result.unwrap_err().to_string(), "primary failed");
    assert!(admission.tasks.is_empty());
    assert_eq!(admission.connections.available_permits(), 1);
}

#[cfg(test)]
fn test_admission(route: Option<RecoveryCoordinator>) -> Admission {
    Admission {
        shutdown: CancellationToken::new(),
        fatal: CancellationToken::new(),
        route,
        tasks: TaskTracker::new(),
        auth: Default::default(),
        connections: Arc::new(tokio::sync::Semaphore::new(1)),
        limits: Default::default(),
    }
}

#[cfg(test)]
#[tokio::test]
async fn fatal_deadline_covers_blocking_recovery() {
    const CHILD: &str = "KIQME_TEST_FATAL_DEADLINE_CHILD";
    if env::var_os(CHILD).is_none() {
        let start = std::time::Instant::now();
        let status = std::process::Command::new(env::current_exe().unwrap())
            .args(["--exact", "fatal_deadline_covers_blocking_recovery"])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(1));
        assert!(start.elapsed() >= Duration::from_secs(1));
        assert!(start.elapsed() < Duration::from_secs(5));
        return;
    }
    let admission = test_admission(None);
    let (started, wait) = tokio::sync::oneshot::channel();
    admission.tasks.spawn_blocking(move || {
        started.send(()).unwrap();
        std::thread::sleep(Duration::from_secs(6));
    });
    wait.await.unwrap();
    let failure = Err(io::Error::other("accept failed during recovery"));
    let _ = admission.finish_process(failure, 1).await;
    panic!("watchdog failed to exit");
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn discovery_leaves_foreign_files_and_links_untouched_even_when_disabled() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = tempfile::tempdir().unwrap();
    for kind in ["text", "empty", "redb", "symlink", "hardlink"] {
        let data = dir.path().join(kind);
        let journal = data.with_extension("ingress");
        let target = dir.path().join(format!("{kind}-target"));
        let observed = match kind {
            "text" => {
                std::fs::write(&journal, b"unrelated").unwrap();
                &journal
            }
            "empty" => {
                std::fs::File::create(&journal).unwrap();
                &journal
            }
            "redb" => {
                drop(Store::open(&journal).unwrap());
                &journal
            }
            _ => {
                drop(RecoveryCoordinator::loading(&target).unwrap());
                if kind == "symlink" {
                    symlink(&target, &journal).unwrap();
                } else {
                    std::fs::hard_link(&target, &journal).unwrap();
                }
                &target
            }
        };
        std::fs::set_permissions(observed, std::fs::Permissions::from_mode(0o644)).unwrap();
        let before = std::fs::read(observed).unwrap();
        for addr in [None, Some("127.0.0.1:0")] {
            let mut admission = test_admission(None);
            let result = admission
                .open_store(
                    Some(data.display().to_string()),
                    Store::DEFAULT_CACHE_BYTES,
                    addr,
                    &mut 0,
                    100,
                )
                .await;
            assert!(result.is_err(), "{kind}");
            assert!(admission.route.is_none());
            assert!(!data.exists());
            assert_eq!(
                observed.metadata().unwrap().permissions().mode() & 0o777,
                0o644
            );
            assert!(std::fs::read(observed).unwrap() == before, "{kind} changed");
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn disabled_admission_opens_primary_without_creating_a_journal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let mut admission = test_admission(None);
    let (_, listener) = admission
        .open_store(
            Some(path.display().to_string()),
            Store::DEFAULT_CACHE_BYTES,
            None,
            &mut 0,
            100,
        )
        .await
        .unwrap();
    assert!(listener.is_none());
    assert!(path.exists());
    assert!(!path.with_extension("ingress").exists());
}

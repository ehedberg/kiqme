mod config;
use config::Config;
use kiqme::{
    resp::Limits,
    server::{Authentication, serve_until_shutdown},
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
        signal = shutdown_signal() => {
            signal?;
            // Runtime teardown waits for blocking jobs even after task cancellation.
            // Keep a process deadline through database close and log flushing.
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(shutdown_seconds.into()));
                tracing::error!(event="shutdown_timeout", "forcing exit after shutdown deadline");
                std::process::exit(1);
            });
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

#[cfg(unix)]
async fn shutdown_signal() -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = term.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

async fn run_server(
    config: Config,
    shutdown: CancellationToken,
    dropped_logs: tracing_appender::non_blocking::ErrorCounter,
) -> io::Result<()> {
    let Config {
        requirepass: password,
        username,
        max_frame: frame_bytes,
        max_args: arguments,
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
    let limits = Limits {
        frame_bytes,
        arguments,
    };
    let auth = Arc::new(match password.filter(|p| !p.is_empty()) {
        Some(password) => Authentication::new(username.into_bytes(), password.into_bytes()),
        None => Authentication::default(),
    });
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
    let store = if let Some(path) = data {
        tokio::task::spawn_blocking(move || kiqme::store::Store::open_with_cache(path, cache_bytes))
            .await
            .map_err(io::Error::other)??
    } else {
        kiqme::store::Store::default()
    };
    if shutdown.is_cancelled() {
        return Ok(());
    }
    let tasks = TaskTracker::new();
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
    let listener = TcpListener::bind(addr).await?;
    if let Some(addr) = metrics_addr {
        let metrics_listener = TcpListener::bind(addr).await?;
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
    let connections = Arc::new(tokio::sync::Semaphore::new(max_connections));
    for id in 1i64.. {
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
        stream.set_nodelay(true)?;
        let store = store.clone();
        let auth = auth.clone();
        let stop = shutdown.clone();
        tasks.spawn(async move {
            let _permit = permit;
            if let Err(e) = serve_until_shutdown(stream, limits, id, store, auth, stop).await {
                tracing::debug!(event = "connection_closed", connection_id = id, error_kind = ?e.kind(), "connection ended with I/O error");
            }
        });
    }
    drop(listener);
    tasks.close();
    tasks.wait().await;
    drop(store);
    Ok(())
}

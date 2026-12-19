use kiqme::{resp::Limits, server::serve};
use std::{env, io, sync::Arc};

use tokio::net::TcpListener;
#[tokio::main]
async fn main() -> io::Result<()> {
    let mut limits = Limits::default();
    let mut data = None;
    let mut cache_bytes = kiqme::store::Store::DEFAULT_CACHE_BYTES;
    let mut max_connections = 128;
    let mut addr = "127.0.0.1:6380".to_string();
    let mut args = env::args().skip(1);
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid arguments, try --help");
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-V" | "--version" => {
                println!("kiqme {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "-h" | "--help" => {
                println!(
                    "Usage: kiqme [--bind HOST:PORT] [--max-frame BYTES] [--max-args COUNT] [--data PATH] [--cache-bytes BYTES] [--max-connections COUNT]"
                );
                return Ok(());
            }
            "--data" => data = Some(args.next().ok_or_else(invalid)?),
            "--bind" => addr = args.next().ok_or_else(invalid)?,
            "--max-frame" | "--max-args" | "--cache-bytes" | "--max-connections" => {
                let n = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .filter(|&n| n > 0)
                    .ok_or_else(invalid)?;
                match arg.as_str() {
                    "--max-frame" => limits.frame_bytes = n,
                    "--max-args" => limits.arguments = n,
                    "--cache-bytes" => cache_bytes = n,
                    "--max-connections" => max_connections = n,
                    _ => unreachable!(),
                }
            }
            _ => return Err(invalid()),
        }
    }
    let store = if let Some(path) = data {
        tokio::task::spawn_blocking(move || kiqme::store::Store::open_with_cache(path, cache_bytes))
            .await
            .map_err(io::Error::other)??
    } else {
        kiqme::store::Store::default()
    };
    let listener = TcpListener::bind(addr).await?;
    eprintln!("kiqme listening on {}", listener.local_addr()?);
    let cleaner = store.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let cleaner = cleaner.clone();
            match tokio::task::spawn_blocking(move || cleaner.purge()).await {
                Ok(Ok(())) => (),
                failure => eprintln!("expiry sweep failed: {failure:?}"),
            }
        }
    });
    let connections = Arc::new(tokio::sync::Semaphore::new(max_connections));
    for id in 1i64.. {
        // Acquire before accept: idle sockets cannot create unlimited tasks or
        // request/transaction buffers while the writer is backpressured.
        let permit = connections
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let store = store.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = serve(stream, limits, id, store).await {
                eprintln!("connection {id}: {e}");
            }
        });
    }
    Ok(())
}

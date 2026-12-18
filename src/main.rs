use kiqme::{resp::Limits, server::serve};
use std::{env, io};

use tokio::net::TcpListener;
#[tokio::main]
async fn main() -> io::Result<()> {
    let mut limits = Limits::default();
    let mut data = None;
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
                    "Usage: kiqme [--bind HOST:PORT] [--max-frame BYTES] [--max-args COUNT] [--data PATH]"
                );
                return Ok(());
            }
            "--data" => data = Some(args.next().ok_or_else(invalid)?),
            "--bind" => addr = args.next().ok_or_else(invalid)?,
            "--max-frame" | "--max-args" => {
                let n = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .filter(|&n| n > 0)
                    .ok_or_else(invalid)?;
                if arg == "--max-frame" {
                    limits.frame_bytes = n;
                } else {
                    limits.arguments = n;
                }
            }
            _ => return Err(invalid()),
        }
    }
    let store = if let Some(path) = data {
        tokio::task::spawn_blocking(move || kiqme::store::Store::open(path))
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
    for id in 1i64.. {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let store = store.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(stream, limits, id, store).await {
                eprintln!("connection {id}: {e}");
            }
        });
    }
    Ok(())
}

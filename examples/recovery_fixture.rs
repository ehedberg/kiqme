//! Loopback-only fixture for sidekiq_recovery_smoke.rb. The test controls
//! publication via stdin without a production delay or test-only RESP command.
use kiqme::{
    server::serve_until_shutdown,
    store::{RecoveryCoordinator, Store},
};
use std::{io, path::PathBuf};
use tokio::net::TcpListener;
#[tokio::main(worker_threads = 2)]
async fn main() -> io::Result<()> {
    let path = PathBuf::from(std::env::args_os().nth(1).expect("database path"));
    let route = RecoveryCoordinator::paired(&path, true)?;
    let listener = TcpListener::bind((
        "127.0.0.1",
        std::env::args()
            .nth(2)
            .unwrap_or_default()
            .parse()
            .unwrap_or(0),
    ))
    .await?;
    println!("{}", listener.local_addr()?.port());
    let owner = route.clone();
    let mut publish = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        io::stdin().read_line(&mut line)?;
        if line.trim() != "publish" {
            return Err(io::Error::other("expected publish"));
        }
        owner
            .open_primary(path, Store::DEFAULT_CACHE_BYTES)?
            .recover()
    });
    let mut published = false;
    let mut id = 0;
    loop {
        tokio::select! {
            result=&mut publish, if !published=>{let store=result??;
                published=true;
                println!("ready");
                tokio::task::spawn_blocking(move || {
                    let mut line=String::new();
                    if io::stdin().read_line(&mut line).is_ok() && line.trim()=="sweep" {
                        store.purge().expect("maintenance sweep");
                        println!("saved");
                    }
                });}
            socket=listener.accept()=>{
                let (socket,_)=socket?;
                id+=1;
                tokio::spawn(serve_until_shutdown(socket,Default::default(),id,route.clone(),Default::default(),Default::default()));
            }
        }
    }
}

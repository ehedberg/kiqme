use kiqme::{
    server::serve_until_shutdown,
    store::{RecoveryCoordinator, Store},
};
use std::path::Path;
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, DuplexStream},
    task::JoinHandle,
    time::{Duration, sleep, timeout},
};

pub fn connect(
    store: &(impl Clone + Into<RecoveryCoordinator>),
) -> (DuplexStream, JoinHandle<io::Result<()>>) {
    let (c, s) = io::duplex(65536);
    (
        c,
        tokio::spawn(serve_until_shutdown(
            s,
            Default::default(),
            1,
            store.clone().into(),
            Default::default(),
            Default::default(),
        )),
    )
}
pub async fn send(c: &mut DuplexStream, commands: &str) {
    let mut wire = vec![];
    for command in commands.lines() {
        let args: Vec<_> = command.split_whitespace().collect();
        wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
        }
    }
    c.write_all(&wire).await.unwrap();
}
pub async fn expect(c: &mut DuplexStream, expected: &[u8]) {
    let mut bytes = vec![0; expected.len()];
    timeout(Duration::from_secs(10), c.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, expected);
}
pub async fn close(mut c: DuplexStream, task: JoinHandle<io::Result<()>>) {
    c.shutdown().await.unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
pub async fn load_script(c: &mut DuplexStream) {
    let source = include_bytes!("../../scripts/sidekiq_zpopbyscore.lua");
    let mut wire =
        format!("*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n${}\r\n", source.len()).into_bytes();
    wire.extend_from_slice(source);
    wire.extend_from_slice(b"\r\n");
    c.write_all(&wire).await.unwrap();
    expect(c, b"$40\r\n000a4c2f82df69db1780053377a2c9b0741570e0\r\n").await;
}

// Re-executed in a separate process so Child::kill is a real SIGKILL on Unix,
// never a clean Store drop. The child prints only a fixed readiness marker.
#[test]
fn persistence_child() {
    let Ok(path) = std::env::var("KIQME_PERSISTENCE_CHILD") else {
        return;
    };
    let mode = std::env::var("KIQME_PERSISTENCE_MODE").unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = if mode=="full" || mode=="dirty" {RecoveryCoordinator::paired(Path::new(&path),true).unwrap()} else if mode.starts_with("ingress") {
            RecoveryCoordinator::loading(Path::new(&path)).unwrap()
        } else {
            Store::open(Path::new(&path)).unwrap().into()
        };
        let (mut c, _task) = connect(&store);
        // Keep the primary open until SIGKILL so drop cannot flush cleanup.
        let mut recovering = None;
        if mode=="dirty" {
            store.open_primary(Path::new(&path),Store::DEFAULT_CACHE_BYTES).unwrap().recover().unwrap();
            send(&mut c,"LPUSH worker-signals TERM\nLPUSH queue:q item").await;
            expect(&mut c,b":1\r\n:1\r\n").await;
        } else if mode=="full" {
            send(&mut c,"INCRBY stat:failed 1\nZADD retry 1 job\nRPUSH queue:q work\nMULTI\nZADD dead 2 deadjob\nZREMRANGEBYSCORE dead -inf 1\nZREMRANGEBYRANK dead 0 -10\nEXEC").await;
            expect(&mut c,b":1\r\n:1\r\n:1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n:1\r\n:0\r\n:0\r\n").await;
        } else if mode == "ingress-replay" {
            let data = Path::new(&path).with_extension("primary");
            let primary = Store::open(&data).unwrap();
            let (mut setup, task) = connect(&primary);
            send(&mut setup, "SET queue:blocked string").await;
            expect(&mut setup,b"+OK\r\n").await;
            close(setup,task).await;
            drop(primary);
            let owner = store.open_primary(&data, Store::DEFAULT_CACHE_BYTES).unwrap();
            let jobs = (0..260).map(|i| format!("LPUSH queue:q {i}\n")).collect::<String>();
            send(&mut c, &(jobs+"LPUSH queue:blocked last")).await;
            expect(&mut c, &b":1\r\n".repeat(261)).await;
            // Two complete batches retire. The last one fails on a wrong type.
            recovering = Some(owner.diagnostics());
            assert!(owner.recover().is_err());
        } else if mode == "ingress" {
            send(&mut c,"SADD queues q\nLPUSH queue:q a b\nZADD schedule 42 job").await;
            expect(&mut c,b":1\r\n:2\r\n:1\r\n").await;
        } else if mode == "list-journal" {
            send(&mut c, "RPUSH q a b c\nPEXPIRE q 600000\nRPUSH reset old").await;
            expect(&mut c, b":3\r\n:1\r\n:1\r\n").await;
            send(&mut c, "MULTI\nLPUSH q front\nRPOP q\nLREM q -1 a\nPERSIST q\nRPUSH q tail\nEXEC\nBRPOP q 0\nLPOP reset\nRPUSH reset new").await;
            expect(&mut c, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*5\r\n:4\r\n$1\r\nc\r\n:1\r\n:1\r\n:3\r\n*2\r\n$1\r\nq\r\n$4\r\ntail\r\n$3\r\nold\r\n:1\r\n").await;
        } else if mode == "pipeline" {
            send(&mut c, &"INCR counter\n".repeat(16)).await;
            let expected: String = (1..=16).map(|n| format!(":{n}\r\n")).collect();
            expect(&mut c, expected.as_bytes()).await;
        } else if mode == "queued" {
            send(&mut c, "SET durable yes\nMULTI\nSET queued nope").await;
            expect(&mut c, b"+OK\r\n+OK\r\n+QUEUED\r\n").await;
        } else {
            send(&mut c, "MULTI\nSET a 0\nSELECT 1\nSET b 0\nEXEC\nSELECT 0").await;
            expect(
                &mut c,
                b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n",
            )
            .await;
        }
        let _keep_open = recovering;
        use std::io::Write;
        println!("KIQME_DURABLE_READY");
        std::io::stdout().flush().unwrap();
        if mode == "racing" {
            for n in 1..=u64::MAX {
                send(
                    &mut c,
                    &format!("MULTI\nSET a {n}\nSELECT 1\nSET b {n}\nEXEC\nSELECT 0"),
                )
                .await;
                expect(
                    &mut c,
                    b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n",
                )
                .await;
            }
        }
        loop {
            sleep(Duration::from_secs(60)).await;
        }
    });
}
#[cfg(unix)]
pub fn kill_child(path: &Path, mode: &str) {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
        sync::mpsc,
    };
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut child = Child(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "common::persistence_child", "--nocapture"])
            .env("KIQME_PERSISTENCE_CHILD", path)
            .env("KIQME_PERSISTENCE_MODE", mode)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if line.unwrap().ends_with("KIQME_DURABLE_READY") {
                let _ = tx.send(());
                break;
            }
        }
    });
    rx.recv_timeout(std::time::Duration::from_secs(20))
        .expect("child failed before durable acknowledgement");
    if mode == "racing" {
        std::thread::sleep(std::time::Duration::from_millis(15));
    }
    child.0.kill().unwrap();
    assert!(!child.0.wait().unwrap().success());
    reader.join().unwrap();
}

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

fn connect(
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
async fn send(c: &mut DuplexStream, commands: &str) {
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
async fn expect(c: &mut DuplexStream, expected: &[u8]) {
    let mut bytes = vec![0; expected.len()];
    timeout(Duration::from_secs(10), c.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, expected);
}
async fn close(mut c: DuplexStream, task: JoinHandle<io::Result<()>>) {
    c.shutdown().await.unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
async fn load_script(c: &mut DuplexStream) {
    let source = include_bytes!("../scripts/sidekiq_zpopbyscore.lua");
    let mut wire =
        format!("*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n${}\r\n", source.len()).into_bytes();
    wire.extend_from_slice(source);
    wire.extend_from_slice(b"\r\n");
    c.write_all(&wire).await.unwrap();
    expect(c, b"$40\r\n000a4c2f82df69db1780053377a2c9b0741570e0\r\n").await;
}

#[tokio::test]
async fn restart_preserves_all_types_transactions_and_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c,"MULTI\nSET s bytes\nRPUSH q a b c\nHSET h a 1 b 2\nSADD set a b\nZADD z 1 a 2 b\nSELECT 3\nSET db other\nEXEC\nSELECT 0\nLPUSH q front\nRPOP q\nLREM q 1 b\nHDEL h b\nSREM set b\nZINCRBY z 3 a\nBITFIELD bits SET u16 #1 42\nSET gone x\nDEL gone").await;
    expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*7\r\n+OK\r\n:3\r\n:2\r\n:2\r\n:2\r\n+OK\r\n+OK\r\n+OK\r\n:4\r\n$1\r\nc\r\n:1\r\n:1\r\n:1\r\n$1\r\n4\r\n*1\r\n:0\r\n+OK\r\n:1\r\n").await;
    load_script(&mut c).await;
    close(c, task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c,"GET s\nLRANGE q 0 -1\nHGETALL h\nSCARD set\nSISMEMBER set a\nZRANGE z 0 -1 WITHSCORES\nBITFIELD_RO bits GET u16 #1\nEXISTS gone\nSELECT 3\nGET db\nSELECT 0\nSCRIPT EXISTS 000a4c2f82df69db1780053377a2c9b0741570e0").await;
    expect(&mut c,b"$5\r\nbytes\r\n*2\r\n$5\r\nfront\r\n$1\r\na\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n:1\r\n:1\r\n*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\n4\r\n*1\r\n:42\r\n:0\r\n+OK\r\n$5\r\nother\r\n+OK\r\n*1\r\n:0\r\n").await;
    send(&mut c,"MULTI\nHSET s wrong type\nSET after yes\nEXEC\nMULTI\nSET discarded nope\nDISCARD\nFLUSHDB\nSELECT 3\nGET db").await;
    expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n+OK\r\n+OK\r\n+QUEUED\r\n+OK\r\n+OK\r\n+OK\r\n$5\r\nother\r\n").await;
    close(c, task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(
        &mut c,
        "EXISTS s q h set z bits after discarded\nSELECT 3\nGET db",
    )
    .await;
    expect(&mut c, b":0\r\n+OK\r\n$5\r\nother\r\n").await;
    close(c, task).await;
}

#[tokio::test]
async fn expiration_is_absolute_across_downtime_and_updates_do_not_refresh_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c,"SET expired x PX 2000\nHSET h a 1\nPEXPIRE h 2000\nHSET h b 2\nSET kept x EX 60\nSET persistent x PX 2000\nPERSIST persistent").await;
    expect(&mut c, b"+OK\r\n:1\r\n:1\r\n:1\r\n+OK\r\n+OK\r\n:1\r\n").await;
    close(c, task).await;
    drop(store);
    sleep(Duration::from_millis(2100)).await;
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(
        &mut c,
        "EXISTS expired h\nGET kept\nTTL persistent\nHSET h new fresh\nHGETALL h",
    )
    .await;
    expect(
        &mut c,
        b":0\r\n$1\r\nx\r\n:-1\r\n:1\r\n*2\r\n$3\r\nnew\r\n$5\r\nfresh\r\n",
    )
    .await;
    close(c, task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c, "HGETALL h").await;
    expect(&mut c, b"*2\r\n$3\r\nnew\r\n$5\r\nfresh\r\n").await;
    close(c, task).await;
}

#[tokio::test]
async fn brpop_and_scheduler_removals_are_durable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    load_script(&mut c).await;
    send(&mut c,"RPUSH q one two\nBRPOP q 0\nZADD schedule 1 due 100 future\nEVALSHA 000a4c2f82df69db1780053377a2c9b0741570e0 1 schedule 1").await;
    expect(
        &mut c,
        b":2\r\n*2\r\n$1\r\nq\r\n$3\r\ntwo\r\n:2\r\n$3\r\ndue\r\n",
    )
    .await;
    close(c, task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c,"LRANGE q 0 -1\nZRANGE schedule 0 -1\nEVALSHA 000a4c2f82df69db1780053377a2c9b0741570e0 1 schedule 100").await;
    expect(&mut c,b"*1\r\n$3\r\none\r\n*1\r\n$6\r\nfuture\r\n-NOSCRIPT No matching script. Please use EVAL.\r\n").await;
    close(c, task).await;
}

#[test]
fn invalid_files_schema_versions_and_double_open_fail_without_resetting_data() {
    use redb::TableDefinition;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    std::fs::write(&path, b"not a redb database").unwrap();
    assert!(Store::open(&path).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"not a redb database");
    std::fs::remove_file(&path).unwrap();
    let store = Store::open(&path).unwrap();
    assert!(Store::open(&path).is_err());
    drop(store);
    let db = redb::Database::open(&path).unwrap();
    let tx = db.begin_write().unwrap();
    {
        let mut schema = tx
            .open_table(TableDefinition::<u8, u64>::new("kiqme_schema"))
            .unwrap();
        schema.insert(0, 999).unwrap();
    }
    tx.commit().unwrap();
    drop(db);
    assert!(Store::open(&path).is_err());
    let bad_record = dir.path().join("bad-record.redb");
    drop(Store::open(&bad_record).unwrap());
    let db = redb::Database::open(&bad_record).unwrap();
    let tx = db.begin_write().unwrap();
    {
        let mut records = tx
            .open_table(TableDefinition::<&[u8], &[u8]>::new("kiqme_records"))
            .unwrap();
        records
            .insert(&b"\0\0\0\0\x01x\0"[..], &[1, 0][..])
            .unwrap();
    }
    tx.commit().unwrap();
    drop(db);
    assert!(Store::open(&bad_record).is_err()); // String metadata without a value record.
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
        let store = if mode=="full" {RecoveryCoordinator::paired(Path::new(&path),true).unwrap()} else if mode.starts_with("ingress") {
            RecoveryCoordinator::loading(Path::new(&path)).unwrap()
        } else {
            Store::open(Path::new(&path)).unwrap().into()
        };
        let (mut c, _task) = connect(&store);
        // Keep the primary open until SIGKILL so drop cannot flush cleanup.
        let mut recovering = None;
        if mode=="full" {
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
fn kill_child(path: &Path, mode: &str) {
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
            .args(["--exact", "persistence_child", "--nocapture"])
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
#[cfg(unix)]
#[tokio::test]
async fn sigkill_preserves_acknowledged_writes_and_discards_queued_commands() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    kill_child(&path, "queued");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c, "GET durable\nEXISTS queued").await;
    expect(&mut c, b"$3\r\nyes\r\n:0\r\n").await;
    close(c, task).await;
}
#[cfg(unix)]
#[tokio::test]
async fn sigkill_during_exec_loop_never_recovers_a_partial_cross_database_transaction() {
    for _ in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.redb");
        kill_child(&path, "racing");
        let store = Store::open(&path).unwrap();
        let (mut c, task) = connect(&store);
        send(&mut c, "GET a\nSELECT 1\nGET b").await;
        async fn value(c: &mut DuplexStream) -> Vec<u8> {
            let mut line = vec![];
            while !line.ends_with(b"\r\n") {
                line.push(c.read_u8().await.unwrap());
            }
            assert_eq!(line[0], b'$');
            let n = std::str::from_utf8(&line[1..line.len() - 2])
                .unwrap()
                .parse::<usize>()
                .unwrap();
            let mut value = vec![0; n + 2];
            c.read_exact(&mut value).await.unwrap();
            value.truncate(n);
            value
        }
        let a = timeout(Duration::from_secs(10), value(&mut c))
            .await
            .unwrap();
        expect(&mut c, b"+OK\r\n").await;
        let b = timeout(Duration::from_secs(10), value(&mut c))
            .await
            .unwrap();
        assert_eq!(a, b);
        close(c, task).await;
    }
}

#[cfg(unix)]
#[test]
#[ignore = "requires loopback TCP sockets"]
fn data_flag_recovers_after_sigkill_of_the_real_server() {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::{SocketAddr, TcpStream},
        process::{Command, Stdio},
        sync::mpsc,
    };
    struct Server(std::process::Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    fn start(path: &Path) -> (Server, TcpStream) {
        let mut server = Server(
            Command::new(env!("CARGO_BIN_EXE_kiqme"))
                .args(["--bind", "127.0.0.1:0", "--log-format", "json", "--data"])
                .env("KIQME_LOG_FILTER", "info")
                .arg(path)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let stderr = server.0.stderr.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let line = line.unwrap();
                let event: serde_json::Value = serde_json::from_str(&line).unwrap();
                if event["fields"]["event"] == "listening" {
                    let addr = event["fields"]["address"].as_str().unwrap();
                    tx.send(addr.parse::<SocketAddr>().unwrap()).unwrap();
                    break;
                }
            }
        });
        let addr = rx.recv_timeout(std::time::Duration::from_secs(20)).unwrap();
        let c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        (server, c)
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cli.redb");
    let (mut server, mut client) = start(&path);
    client
        .write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n")
        .unwrap();
    let mut ok = [0; 5];
    client.read_exact(&mut ok).unwrap();
    assert_eq!(&ok, b"+OK\r\n");
    server.0.kill().unwrap();
    server.0.wait().unwrap();
    drop(client);
    drop(server);
    let (_server, mut client) = start(&path);
    client
        .write_all(b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n")
        .unwrap();
    let mut reply = [0; 11];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"$5\r\nvalue\r\n");
}

#[tokio::test]
async fn binary_keys_fields_members_and_duplicate_list_items_round_trip() {
    async fn args(c: &mut DuplexStream, args: &[&[u8]]) {
        let mut wire = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg);
            wire.extend_from_slice(b"\r\n");
        }
        c.write_all(&wire).await.unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("binary.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    args(&mut c, &[b"SET", b"", b"\0\xff\r\n"]).await;
    expect(&mut c, b"+OK\r\n").await;
    args(&mut c, &[b"SET", b"empty", b""]).await;
    expect(&mut c, b"+OK\r\n").await;
    args(&mut c, &[b"HSET", b"\0", b"\0\xff", b"\r\n"]).await;
    expect(&mut c, b":1\r\n").await;
    args(&mut c, &[b"SADD", b"\0\0", b"", b"\0\xff"]).await;
    expect(&mut c, b":2\r\n").await;
    args(&mut c, &[b"ZADD", b"\xff", b"+inf", b"\0\xff"]).await;
    expect(&mut c, b":1\r\n").await;
    args(&mut c, &[b"RPUSH", b"q", b"same", b"same"]).await;
    expect(&mut c, b":2\r\n").await;
    close(c, task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    args(&mut c, &[b"GET", b""]).await;
    expect(&mut c, b"$4\r\n\0\xff\r\n\r\n").await;
    args(&mut c, &[b"GET", b"empty"]).await;
    expect(&mut c, b"$0\r\n\r\n").await;
    args(&mut c, &[b"HGET", b"\0", b"\0\xff"]).await;
    expect(&mut c, b"$2\r\n\r\n\r\n").await;
    args(&mut c, &[b"SISMEMBER", b"\0\0", b""]).await;
    expect(&mut c, b":1\r\n").await;
    args(&mut c, &[b"ZRANGE", b"\xff", b"0", b"-1", b"WITHSCORES"]).await;
    expect(&mut c, b"*2\r\n$2\r\n\0\xff\r\n$3\r\ninf\r\n").await;
    send(&mut c, "LRANGE q 0 -1\nLREM q -1 same\nLLEN q").await;
    expect(&mut c, b"*2\r\n$4\r\nsame\r\n$4\r\nsame\r\n:1\r\n:1\r\n").await;
    close(c, task).await;
}

#[tokio::test]
async fn exec_runtime_errors_commit_successes_while_disconnect_discards_queued_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("exec.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(
        &mut c,
        "MULTI\nSET a text\nINCR a\nSET b yes\nEXEC\nMULTI\nSET b overwritten",
    )
    .await;
    expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n-ERR value is not an integer or out of range\r\n+OK\r\n+OK\r\n+QUEUED\r\n").await;
    close(c, task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c, "MGET a b").await;
    expect(&mut c, b"*2\r\n$4\r\ntext\r\n$3\r\nyes\r\n").await;
    close(c, task).await;
}

#[tokio::test]
async fn pipeline_exec_and_blocking_pop_are_ordered_and_durable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("barriers.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    let (mut producer, producer_task) = connect(&store);
    send(
        &mut c,
        "MULTI\nRPUSH q before\nEXEC\nBRPOP q 0\nBRPOP q 0\nSET after yes\nGET after",
    )
    .await;
    expect(
        &mut c,
        b"+OK\r\n+QUEUED\r\n*1\r\n:1\r\n*2\r\n$1\r\nq\r\n$6\r\nbefore\r\n",
    )
    .await;
    send(&mut producer, "GET after").await;
    expect(&mut producer, b"$-1\r\n").await;
    send(&mut producer, "RPUSH q later").await;
    expect(&mut producer, b":1\r\n").await;
    expect(
        &mut c,
        b"*2\r\n$1\r\nq\r\n$5\r\nlater\r\n+OK\r\n$3\r\nyes\r\n",
    )
    .await;
    close(c, task).await;
    close(producer, producer_task).await;
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(
        &mut c,
        "LLEN q\nGET after\nMULTI\nBRPOP q 0\nSET inside yes\nEXEC",
    )
    .await;
    expect(
        &mut c,
        b":0\r\n$3\r\nyes\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n*-1\r\n+OK\r\n",
    )
    .await;
    close(c, task).await;
}

#[tokio::test]
async fn persistent_pipeline_keeps_valid_prefix_on_protocol_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prefix.redb");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(
        &mut c,
        "SET prefix saved\nHELLO 3\nSELECT 2\nSET other saved",
    )
    .await;
    c.write_all(b"!invalid\r\n").await.unwrap();
    let mut output = Vec::new();
    c.read_to_end(&mut output).await.unwrap();
    assert!(output.starts_with(b"+OK\r\n%7\r\n"));
    assert!(output.ends_with(b"+OK\r\n+OK\r\n-ERR Protocol error: unexpected type\r\n"));
    task.await.unwrap().unwrap();
    drop(store);
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c, "GET prefix\nSELECT 2\nGET other").await;
    expect(&mut c, b"$5\r\nsaved\r\n+OK\r\n$5\r\nsaved\r\n").await;
    close(c, task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_recovers_every_acknowledged_pipeline_increment() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipeline.redb");
    kill_child(&path, "pipeline");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c, "GET counter").await;
    expect(&mut c, b"$2\r\n16\r\n").await;
    close(c, task).await;
}

#[tokio::test]
async fn exec_spanning_pipeline_batches_is_indivisible_to_other_clients() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("exec.redb")).unwrap();
    let (mut writer, writer_task) = connect(&store);
    let (mut reader, reader_task) = connect(&store);
    // More than the server's 64-request envelope: queued writes must stay private.
    send(&mut writer, &format!("MULTI\n{}", "INCR x\n".repeat(100))).await;
    expect(
        &mut writer,
        format!("+OK\r\n{}", "+QUEUED\r\n".repeat(100)).as_bytes(),
    )
    .await;
    send(&mut reader, "GET x").await;
    expect(&mut reader, b"$-1\r\n").await;
    send(&mut writer, "EXEC\nGET x").await;
    let expected = format!(
        "*100\r\n{}$3\r\n100\r\n",
        (1..=100).map(|n| format!(":{n}\r\n")).collect::<String>()
    );
    expect(&mut writer, expected.as_bytes()).await;
    send(&mut reader, "GET x").await;
    expect(&mut reader, b"$3\r\n100\r\n").await;
    close(writer, writer_task).await;
    close(reader, reader_task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_recovers_incremental_list_removals_recreation_and_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("list-journal.redb");
    kill_child(&path, "list-journal");
    let store = Store::open(&path).unwrap();
    let (mut c, task) = connect(&store);
    send(&mut c, "LRANGE q 0 -1\nLRANGE reset 0 -1\nPTTL q").await;
    expect(
        &mut c,
        b"*2\r\n$5\r\nfront\r\n$1\r\nb\r\n*1\r\n$3\r\nnew\r\n:-1\r\n",
    )
    .await;
    close(c, task).await;
}

#[tokio::test]
async fn expiry_options_validate_before_lookup_and_execute_as_runtime_errors() {
    for persistent in [false, true] {
        for protocol in [2, 3] {
            let dir = tempfile::tempdir().unwrap();
            let store = if persistent {
                Store::open(dir.path().join("expiry-options.redb")).unwrap()
            } else {
                Store::default()
            };
            let (mut c, task) = connect(&store);
            if protocol == 3 {
                send(&mut c, "HELLO 3\nPING").await;
                let mut output = vec![];
                while !output.ends_with(b"+PONG\r\n") {
                    output.push(c.read_u8().await.unwrap());
                }
            }
            send(&mut c, "SET live value\nSET expired value PX 1").await;
            expect(&mut c, b"+OK\r\n+OK\r\n").await;
            sleep(Duration::from_millis(5)).await;
            send(
                &mut c,
                "EXPIRE missing nope NX\nPEXPIRE live nope\nPTTL live",
            )
            .await;
            expect(&mut c,b"-ERR value is not an integer or out of range\r\n-ERR value is not an integer or out of range\r\n:-1\r\n").await;
            for command in ["EXPIRE", "PEXPIRE"] {
                for key in ["missing", "live", "expired"] {
                    send(&mut c,&format!("{command} {key} 1 INVALID\n{command} {key} nope INVALID\n{command} {key} 1 NX XX")).await;
                    expect(&mut c,b"-ERR Unsupported option INVALID\r\n-ERR Unsupported option INVALID\r\n-ERR NX and XX, GT or LT options at the same time are not compatible\r\n").await;
                }
            }
            send(&mut c,"PTTL live\nEXPIRE missing 1 NX\nPEXPIRE missing 1 XX\nMULTI\nEXPIRE missing 1 INVALID\nPEXPIRE live 10000 INVALID\nSET after yes\nEXEC\nGET after\nPTTL live").await;
            expect(&mut c,b":-1\r\n:0\r\n:0\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n-ERR Unsupported option INVALID\r\n-ERR Unsupported option INVALID\r\n+OK\r\n$3\r\nyes\r\n:-1\r\n").await;
            close(c, task).await;
        }
    }
}

#[tokio::test]
async fn direct_lists_preserve_resp_versions_exec_errors_and_blocking_order() {
    for resp3 in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("direct-wire.redb");
        let store = Store::open(&path).unwrap();
        let (mut worker, worker_task) = connect(&store);
        let (mut producer, producer_task) = connect(&store);
        if resp3 {
            send(&mut worker, "HELLO 3\nPING").await;
            timeout(Duration::from_secs(5), async {
                let mut hello = Vec::new();
                while !hello.ends_with(b"+PONG\r\n") {
                    hello.push(worker.read_u8().await.unwrap());
                }
            })
            .await
            .unwrap();
        }
        send(&mut worker, "BRPOP first second 0\nLLEN first").await;
        assert!(
            timeout(Duration::from_millis(20), worker.read_u8())
                .await
                .is_err()
        );
        send(&mut producer, "MULTI\nRPUSH second s\nRPUSH first a b\nLRANGE first 0 -1\nLREM first bad a\nSET marker yes\nEXEC").await;
        expect(&mut producer, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*5\r\n:1\r\n:2\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n-ERR value is not an integer or out of range\r\n+OK\r\n").await;
        expect(&mut worker, b"*2\r\n$5\r\nfirst\r\n$1\r\nb\r\n:1\r\n").await;
        send(&mut worker, "RPOP first\nRPOP first").await;
        expect(
            &mut worker,
            if resp3 {
                b"$1\r\na\r\n_\r\n"
            } else {
                b"$1\r\na\r\n$-1\r\n"
            },
        )
        .await;
        close(worker, worker_task).await;
        close(producer, producer_task).await;
        drop(store);
        let store = Store::open(&path).unwrap();
        let (mut c, task) = connect(&store);
        send(&mut c, "GET marker\nRPOP second\nEXISTS first").await;
        expect(&mut c, b"$3\r\nyes\r\n$1\r\ns\r\n:0\r\n").await;
        close(c, task).await;
    }
}

#[test]
fn prototype_rejects_schema_one_without_migrating_it() {
    use redb::{ReadableDatabase, ReadableTable, TableDefinition};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old-schema.redb");
    let db = redb::Database::create(&path).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(TableDefinition::<u8, u64>::new("kiqme_schema"))
        .unwrap()
        .insert(0, 1)
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    assert!(Store::open(&path).is_err());
    let db = redb::Database::open(&path).unwrap();
    assert_eq!(
        db.begin_read()
            .unwrap()
            .open_table(TableDefinition::<u8, u64>::new("kiqme_schema"))
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value(),
        1
    );
}

#[tokio::test]
async fn snapshot_restores_committed_queues_and_deadlines() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.redb");
    assert!(Store::default().snapshot(&path).is_err());
    let store = Store::open(dir.path().join("live.redb")).unwrap();
    let (mut c, task) = connect(&store);
    send(
        &mut c,
        "SELECT 2\nMULTI\nRPUSH q a b\nSET k old EX 600\nEXEC\nMULTI\nLPOP q\nSET k new",
    )
    .await;
    expect(
        &mut c,
        b"+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:2\r\n+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n",
    )
    .await;
    assert!(matches!(
        store.snapshot(&path).unwrap(),
        kiqme::store::SnapshotStatus::Synced
    ));
    send(&mut c, "EXEC").await;
    expect(&mut c, b"*2\r\n$1\r\na\r\n+OK\r\n").await;
    assert_eq!(
        store.snapshot(&path).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    close(c, task).await;
    let restored = Store::open(path).unwrap();
    let (mut c, task) = connect(&restored);
    send(&mut c, "GET k\nSELECT 2\nLRANGE q 0 -1\nGET k\nTTL k").await;
    expect(
        &mut c,
        b"$-1\r\n+OK\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n$3\r\nold\r\n:",
    )
    .await;
    let ttl = timeout(Duration::from_secs(10), async {
        let mut bytes = Vec::new();
        loop {
            let byte = c.read_u8().await.unwrap();
            if byte == b'\r' {
                assert_eq!(c.read_u8().await.unwrap(), b'\n');
                break;
            }
            assert!(bytes.len() < 20);
            bytes.push(byte);
        }
        std::str::from_utf8(&bytes).unwrap().parse::<i64>().unwrap()
    })
    .await
    .unwrap();
    assert!((100..=600).contains(&ttl), "unexpected restored TTL {ttl}");
    close(c, task).await;
}

#[cfg(unix)]
#[test]
fn empty_snapshot_directory_is_rejected_before_startup() {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_kiqme"))
        .current_dir(dir.path())
        .args([
            "--data",
            "live.redb",
            "--snapshot-dir",
            "",
            "--bind",
            "invalid",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid arguments"));
    assert!(!dir.path().join("live.redb").exists());
}

#[tokio::test]
async fn enqueue_during_recovery_and_resume_on_same_connections() {
    let dir = tempfile::tempdir().unwrap();
    let loading = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
    let (mut c, task) = connect(&loading);
    let (mut worker, worker_task) = connect(&loading);
    send(&mut c,"SELECT 2\nSADD queues q q\nlpush queue:q a b\nLPUSH queue:q c\nZADD schedule 1 j\nGET x\nLPUSH other x\nZADD schedule NX 1 j\nBRPOP queue:q 0.01").await;
    expect(&mut c, b"+OK\r\n:2\r\n:2\r\n:1\r\n:1\r\n").await;
    for _ in 0..3 {
        expect(&mut c, b"-LOADING kiqme is recovering\r\n").await;
    }
    expect(&mut c, b"*-1\r\n").await;
    send(&mut worker, "HELLO 3\nPING").await;
    timeout(Duration::from_secs(5), async {
        let mut hello = Vec::new();
        while !hello.ends_with(b"+PONG\r\n") {
            hello.push(worker.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    send(&mut worker, "BRPOP queue:q 0.01\nSELECT 2\nBRPOP queue:q 0").await;
    expect(&mut worker, b"_\r\n").await;
    expect(&mut worker, b"+OK\r\n").await;
    assert!(
        timeout(Duration::from_millis(20), worker.read_u8())
            .await
            .is_err()
    );
    loading
        .open_primary(dir.path().join("primary"), Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    expect(&mut worker, b"*2\r\n$7\r\nqueue:q\r\n$1\r\na\r\n").await;
    send(
        &mut c,
        "SCARD queues\nLRANGE queue:q 0 -1\nZCARD schedule\nSELECT 0\nLLEN queue:q",
    )
    .await;
    expect(
        &mut c,
        b":1\r\n*2\r\n$1\r\nc\r\n$1\r\nb\r\n:1\r\n+OK\r\n:0\r\n",
    )
    .await;
    close(c, task).await;
    close(worker, worker_task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_preserves_acknowledged_ingress_before_primary_open() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("data.ingress");
    kill_child(&journal, "ingress");
    let loading = RecoveryCoordinator::loading(&journal).unwrap();
    loading
        .open_primary(dir.path().join("data"), Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, task) = connect(&loading);
    send(&mut c, "SCARD queues\nLRANGE queue:q 0 -1\nZCARD schedule").await;
    expect(&mut c, b":1\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n:1\r\n").await;
    close(c, task).await;
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_after_batch_cleanup_restores_exact_order_and_retries_failed_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("data.ingress");
    kill_child(&journal, "ingress-replay");
    let data = journal.with_extension("primary");
    let repair = Store::open(&data).unwrap();
    let (mut c, task) = connect(&repair);
    send(&mut c, "LLEN queue:q\nDEL queue:blocked").await;
    expect(&mut c, b":256\r\n:1\r\n").await;
    close(c, task).await;
    drop(repair);
    let loading = RecoveryCoordinator::loading(&journal).unwrap();
    let primary = loading
        .open_primary(&data, Store::DEFAULT_CACHE_BYTES)
        .unwrap();
    let probe = primary.diagnostics();
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 256);
    let (mut c, task) = connect(&loading);
    send(&mut c, "LPUSH queue:q 260").await;
    expect(&mut c, b":1\r\n").await;
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 256);
    primary.recover().unwrap();
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 261);
    send(&mut c, "LRANGE queue:q 0 -1\nRPOP queue:blocked").await;
    let mut expected = String::from("*261\r\n");
    for i in (0..261).rev() {
        expected.push_str(&format!("${}\r\n{i}\r\n", i.to_string().len()));
    }
    expected.push_str("$4\r\nlast\r\n");
    expect(&mut c, expected.as_bytes()).await;
    close(c, task).await;
}

#[tokio::test]
async fn rejected_transactions_stay_inert_across_cutover_and_brpop() {
    for end in ["EXEC", "DISCARD"] {
        let dir = tempfile::tempdir().unwrap();
        let route = RecoveryCoordinator::loading(&dir.path().join("journal")).unwrap();
        let (mut c, task) = connect(&route);
        let loading = b"-LOADING kiqme is recovering\r\n";
        send(
            &mut c,
            &format!("MULTI\nLPUSH queue:q x\nZADD schedule 1 x\n{end}\nMULTI\nSADD queues q"),
        )
        .await;
        expect(&mut c, &loading.repeat(6)).await;
        let primary = route
            .open_primary(dir.path().join("primary"), Store::DEFAULT_CACHE_BYTES)
            .unwrap();
        primary.recover().unwrap();
        send(&mut c,&format!("SET outside x\nLPUSH queue:q y\nBRPOP queue:q 0\n{end}\nEXISTS outside queue:q schedule queues\nMULTI\nLPUSH queue:q valid\nEXEC")).await;
        expect(&mut c, &loading.repeat(4)).await;
        expect(&mut c, b":0\r\n+OK\r\n+QUEUED\r\n*1\r\n:1\r\n").await;
        close(c, task).await;
    }
}

#[tokio::test]
async fn full_recovery_keeps_signals_ordered_and_replays_job_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let backup = dir.path().join("backup");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let store = route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c,"SADD queues q\nLPUSH queue:q existing\nMULTI\nLPUSH host:42:abcdef012345-signals TSTP\nEXPIRE host:42:abcdef012345-signals 60\nEXEC").await;
    expect(
        &mut c,
        b":1\r\n:1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:1\r\n",
    )
    .await;
    close(c, t).await;
    let _status = store.snapshot(&backup).unwrap();
    drop(store);
    drop(route);
    for data in [&path, &backup] {
        let route = RecoveryCoordinator::paired(data, true).unwrap();
        let (mut c, t) = connect(&route);
        send(&mut c,"LLEN queue:q\nLPUSH host:42:abcdef012345-signals TERM\nRPOP host:42:abcdef012345-signals\nINCRBY stat:processed 3\nRPUSH queue:q again\nZADD retry 2 retryjob\nLLEN queue:q").await;
        expect(
            &mut c,
            b":1\r\n:2\r\n$4\r\nTSTP\r\n:3\r\n:1\r\n:1\r\n:1\r\n",
        )
        .await;
        send(&mut c,"MULTI\nZADD dead 3 job\nZREMRANGEBYSCORE dead -inf 1\nZREMRANGEBYRANK dead 0 -100\nEXEC\nMULTI\nLPUSH queue:q invalid\nSET x y\nEXEC").await;
        expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n:1\r\n:0\r\n:0\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n-LOADING kiqme is recovering\r\n").await;
        close(c, t).await;
        drop(route);
        let route = RecoveryCoordinator::paired(data, true).unwrap();
        let (mut c, t) = connect(&route);
        send(&mut c,"RPOP host:42:abcdef012345-signals\nRPOP host:42:abcdef012345-signals\nGET stat:processed").await;
        expect(&mut c, b"$4\r\nTERM\r\n$-1\r\n$1\r\n3\r\n").await;
        route
            .open_primary(data, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        send(
            &mut c,
            "LLEN queue:q\nZCARD retry\nZCARD dead\nGET stat:processed",
        )
        .await;
        expect(&mut c, b":2\r\n:1\r\n:1\r\n$1\r\n3\r\n").await;
        close(c, t).await;
    }
}

#[test]
fn paired_database_rejects_missing_and_mismatched_companions() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    for path in [&a, &b] {
        let route = RecoveryCoordinator::paired(path, false).unwrap();
        route
            .open_primary(path, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
    }
    let other = b.with_extension("ingress");
    std::fs::rename(a.with_extension("ingress"), dir.path().join("saved")).unwrap();
    assert!(RecoveryCoordinator::paired(&a, true).is_err());
    assert!(!a.with_extension("ingress").exists());
    std::fs::rename(other, a.with_extension("ingress")).unwrap();
    assert!(RecoveryCoordinator::paired(&a, true).is_err());
}

#[tokio::test]
async fn full_recovery_does_not_promote_saved_schedule_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let route = RecoveryCoordinator::paired(&path, false).unwrap();
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c, "ZADD schedule 1 due\nZADD schedule 2 due").await;
    expect(&mut c, b":1\r\n:0\r\n").await;
    close(c, t).await;
    drop(route);
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    load_script(&mut c).await;
    send(&mut c,"ZCARD schedule\nEVALSHA 000a4c2f82df69db1780053377a2c9b0741570e0 1 schedule 3\nBRPOP queue:empty 0.01").await;
    expect(&mut c, b":1\r\n$-1\r\n*-1\r\n").await;
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    send(&mut c, "ZCARD schedule").await;
    expect(&mut c, b":1\r\n").await;
    close(c, t).await;
}

#[cfg(unix)]
#[tokio::test]
async fn full_recovery_sigkill_then_disabled_admission_drains_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    kill_child(&path, "full");
    for full in [false, true] {
        let route = RecoveryCoordinator::paired(&path, full).unwrap();
        route
            .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
            .unwrap()
            .recover()
            .unwrap();
        let (mut c, t) = connect(&route);
        send(
            &mut c,
            "GET stat:failed\nZCARD retry\nLLEN queue:q\nZCARD dead",
        )
        .await;
        expect(&mut c, b"$1\r\n1\r\n:1\r\n:1\r\n:1\r\n").await;
        close(c, t).await;
    }
}

#[tokio::test]
async fn full_recovery_rejects_unsupported_transactions_across_publication() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let (mut c, t) = connect(&route);
    send(
        &mut c,
        "MULTI\nLPUSH queue:q discarded\nDISCARD\nMULTI\nLPUSH queue:q rejected\nSET x y",
    )
    .await;
    expect(
        &mut c,
        b"+OK\r\n+QUEUED\r\n+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n",
    )
    .await;
    route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    send(&mut c, "EXEC\nLLEN queue:q\nGET x").await;
    expect(&mut c, b"-LOADING kiqme is recovering\r\n:0\r\n$-1\r\n").await;
    close(c, t).await;
}

#[tokio::test]
async fn paired_snapshot_captures_committed_views_under_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let backup = dir.path().join("snapshot");
    let route = RecoveryCoordinator::paired(&path, true).unwrap();
    let store = route
        .open_primary(&path, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c, "SET seq 0\nSET stat:processed 0").await;
    expect(&mut c, b"+OK\r\n+OK\r\n").await;
    let target = backup.clone();
    let snapshot = tokio::task::spawn_blocking(move || store.snapshot(target));
    for n in 1..=20 {
        send(&mut c, "INCR seq\nINCR stat:processed").await;
        expect(&mut c, format!(":{n}\r\n:{n}\r\n").as_bytes()).await;
    }
    close(c, t).await;
    let _status = snapshot.await.unwrap().unwrap();
    let restore = RecoveryCoordinator::paired(&backup, false).unwrap();
    restore
        .open_primary(&backup, Store::DEFAULT_CACHE_BYTES)
        .unwrap()
        .recover()
        .unwrap();
    let (mut c, t) = connect(&restore);
    send(&mut c, "INCR seq\nINCR stat:processed").await;
    let mut lines = tokio::io::AsyncBufReadExt::lines(tokio::io::BufReader::new(&mut c));
    let mut counts = Vec::new();
    for _ in 0..2 {
        let line = timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        counts.push(line.strip_prefix(':').unwrap().parse::<usize>().unwrap());
    }
    // A snapshot can also land between the two requests if TCP splits the pipeline.
    assert!((counts[1]..=counts[1] + 1).contains(&counts[0]));
    close(c, t).await;
}

#[tokio::test]
async fn worker_state_expires_and_registration_can_use_an_opaque_identity() {
    let dir = tempfile::tempdir().unwrap();
    let route = RecoveryCoordinator::paired(&dir.path().join("db"), true).unwrap();
    let (mut c, t) = connect(&route);
    send(&mut c,"MULTI\nSADD processes alpha\nHSET alpha busy 1\nEXEC\nHGET alpha busy\nLPUSH alpha-signals TERM\nPEXPIRE alpha-signals 1\nPEXPIRE alpha 1").await;
    expect(
        &mut c,
        b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:1\r\n$1\r\n1\r\n:1\r\n:1\r\n:1\r\n",
    )
    .await;
    sleep(Duration::from_millis(20)).await;
    send(&mut c, "RPOP alpha-signals\nHGET alpha busy").await;
    expect(&mut c, b"$-1\r\n$-1\r\n").await;
    close(c, t).await;
}

use kiqme::{resp::Limits, server::serve, store::Store};
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, DuplexStream},
    time::{Duration, timeout},
};

fn connect(store: &Store) -> DuplexStream {
    connect_with_limits(store, Limits::default())
}
fn connect_with_limits(store: &Store, limits: Limits) -> DuplexStream {
    let (c, s) = io::duplex(4096);
    tokio::spawn(serve(s, limits, 1, store.clone()));
    c
}
async fn send(c: &mut DuplexStream, commands: &str) {
    let mut wire = Vec::new();
    for command in commands.lines() {
        let args: Vec<_> = command.split_whitespace().collect();
        wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
        }
    }
    c.write_all(&wire).await.unwrap();
}
async fn read(c: &mut DuplexStream, len: usize) -> Vec<u8> {
    let mut wire = vec![0; len];
    timeout(Duration::from_secs(2), c.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    wire
}
async fn expect(c: &mut DuplexStream, wire: &str) {
    assert_eq!(read(c, wire.len()).await, wire.as_bytes());
}
async fn resp3(c: &mut DuplexStream) {
    send(c, "HELLO 3\nPING").await;
    timeout(Duration::from_secs(2), async {
        let mut hello = Vec::new();
        while !hello.ends_with(b"+PONG\r\n") {
            hello.push(c.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn queued_commands_are_invisible_until_exec_and_select_persists() {
    let store = Store::default();
    let mut a = connect(&store);
    let mut b = connect(&store);
    send(&mut a, "MULTI\nSET x zero\nSELECT 1\nSET x one\nGET x").await;
    expect(
        &mut a,
        "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n",
    )
    .await;
    send(&mut b, "GET x\nSELECT 1\nGET x").await;
    expect(&mut b, "$-1\r\n+OK\r\n$-1\r\n").await;
    send(&mut a, "EXEC\nGET x\nSELECT 0\nGET x\nMULTI\nEXEC").await;
    expect(
        &mut a,
        "*4\r\n+OK\r\n+OK\r\n+OK\r\n$3\r\none\r\n$3\r\none\r\n+OK\r\n$4\r\nzero\r\n+OK\r\n*0\r\n",
    )
    .await;
}

#[tokio::test]
async fn runtime_errors_do_not_rollback_or_stop_later_commands() {
    let mut c = connect(&Store::default());
    send(
        &mut c,
        "MULTI\nSET x text\nLPUSH x job\nINCR x\nSET y done\nEXEC\nGET x\nGET y",
    )
    .await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*4\r\n+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n-ERR value is not an integer or out of range\r\n+OK\r\n$4\r\ntext\r\n$4\r\ndone\r\n").await;
}

#[tokio::test]
async fn queue_errors_abort_and_control_errors_preserve_transaction() {
    let mut c = connect(&Store::default());
    send(&mut c, "EXEC\nDISCARD\nMULTI\nSET x value\nGET\nPING\nEXEC\nGET x\nMULTI\nSET x value\nBOGUS\nEXEC\nGET x\nMULTI\nSET x value\nMULTI\nEXEC\nGET x\nMULTI\nSELECT 1\nSET x ignored\nDISCARD\nGET x").await;
    expect(&mut c, "-ERR EXEC without MULTI\r\n-ERR DISCARD without MULTI\r\n+OK\r\n+QUEUED\r\n-ERR wrong number of arguments for 'get' command\r\n+QUEUED\r\n-EXECABORT Transaction discarded because of previous errors.\r\n$-1\r\n+OK\r\n+QUEUED\r\n-ERR unknown command\r\n-EXECABORT Transaction discarded because of previous errors.\r\n$-1\r\n+OK\r\n+QUEUED\r\n-ERR MULTI calls can not be nested\r\n*1\r\n+OK\r\n$5\r\nvalue\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+OK\r\n$5\r\nvalue\r\n").await;
}

#[tokio::test]
async fn disconnect_discards_and_transaction_memory_is_bounded() {
    let store = Store::default();
    let mut c = connect(&store);
    send(&mut c, "MULTI\nSET x value").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n").await;
    drop(c);
    let mut c = connect_with_limits(
        &store,
        Limits {
            frame_bytes: 60,
            arguments: 8,
        },
    );
    send(
        &mut c,
        "MULTI\nSET x value\nSET y value\nEXEC\nGET x\nGET y",
    )
    .await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n-OOM transaction exceeds configured limits\r\n-EXECABORT Transaction discarded because of previous errors.\r\n$-1\r\n$-1\r\n").await;
}

#[tokio::test]
async fn brpop_is_nonblocking_in_exec_and_resp3_results_keep_their_types() {
    let store = Store::default();
    let mut c = connect(&store);
    resp3(&mut c).await;
    send(&mut c, "MULTI\nBRPOP q 0\nLPUSH q job\nBRPOP q 0\nZADD z 1 member\nZRANGE z 0 -1 WITHSCORES\nSMEMBERS absent\nEXEC").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*6\r\n_\r\n:1\r\n*2\r\n$1\r\nq\r\n$3\r\njob\r\n:1\r\n*1\r\n*2\r\n$6\r\nmember\r\n,1\r\n~0\r\n").await;
}

#[tokio::test]
async fn blocked_consumer_sees_only_the_completed_transaction() {
    let store = Store::default();
    let mut worker = connect(&store);
    let mut producer = connect(&store);
    send(&mut worker, "PING\nBRPOP q 1").await;
    expect(&mut worker, "+PONG\r\n").await;
    send(
        &mut producer,
        "MULTI\nLPUSH q transient\nRPOP q\nLPUSH q final\nEXEC",
    )
    .await;
    expect(
        &mut producer,
        "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n:1\r\n$9\r\ntransient\r\n:1\r\n",
    )
    .await;
    expect(&mut worker, "*2\r\n$1\r\nq\r\n$5\r\nfinal\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_readers_cannot_see_partial_exec() {
    let store = Store::default();
    let mut writer = connect(&store);
    let mut reader = connect(&store);
    send(&mut writer, "MSET left a right a").await;
    expect(&mut writer, "+OK\r\n").await;
    let writes = async {
        for i in 0..200 {
            let v = if i % 2 == 0 { "b" } else { "a" };
            send(
                &mut writer,
                &format!("MULTI\nSET left {v}\nSET right {v}\nEXEC"),
            )
            .await;
            expect(
                &mut writer,
                "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n+OK\r\n",
            )
            .await;
        }
    };
    let reads = async {
        for _ in 0..200 {
            send(&mut reader, "MGET left right").await;
            let reply = read(&mut reader, b"*2\r\n$1\r\na\r\n$1\r\na\r\n".len()).await;
            assert!(
                reply == b"*2\r\n$1\r\na\r\n$1\r\na\r\n"
                    || reply == b"*2\r\n$1\r\nb\r\n$1\r\nb\r\n"
            );
        }
    };
    tokio::join!(writes, reads);
}

#[tokio::test]
async fn exec_arity_errors_reset_and_semantic_errors_happen_at_execution() {
    let mut c = connect(&Store::default());
    send(&mut c, "MULTI\nSET x nope\nEXEC extra\nEXEC\nGET x\nMULTI\nMSET odd val key\nSET x after\nEXEC\nGET x\nMULTI\nSCRIPT BOGUS\nEXEC").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command\r\n-ERR EXEC without MULTI\r\n$-1\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n-ERR wrong number of arguments for 'mset' command\r\n+OK\r\n$5\r\nafter\r\n+OK\r\n-ERR unknown subcommand 'BOGUS'. Try SCRIPT HELP.\r\n-EXECABORT Transaction discarded because of previous errors.\r\n").await;
}

#[tokio::test]
async fn queued_arguments_own_binary_bytes_and_command_count_is_bounded() {
    let store = Store::default();
    let mut c = connect(&store);
    send(&mut c, "MULTI").await;
    expect(&mut c, "+OK\r\n").await;
    let frame = b"*2\r\n$4\r\nECHO\r\n$4\r\n\0\xff\r\n\r\n";
    for part in frame.chunks(3) {
        c.write_all(part).await.unwrap();
    }
    expect(&mut c, "+QUEUED\r\n").await;
    send(&mut c, "EXEC").await;
    assert_eq!(read(&mut c, 14).await, b"*1\r\n$4\r\n\0\xff\r\n\r\n");
    let mut c = connect_with_limits(
        &store,
        Limits {
            frame_bytes: 4096,
            arguments: 2,
        },
    );
    send(&mut c, "MULTI\nPING\nPING\nPING\nEXEC").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n+QUEUED\r\n-OOM transaction exceeds configured limits\r\n-EXECABORT Transaction discarded because of previous errors.\r\n").await;
}

#[tokio::test]
async fn queued_script_cache_operations_execute_in_order() {
    let mut c = connect(&Store::default());
    let script = include_bytes!("../scripts/sidekiq_zpopbyscore.lua");
    let sha = "000a4c2f82df69db1780053377a2c9b0741570e0";
    send(&mut c, "MULTI\nZADD schedule 1 due").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n").await;
    let mut load =
        format!("*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n${}\r\n", script.len()).into_bytes();
    load.extend_from_slice(script);
    load.extend_from_slice(b"\r\n");
    c.write_all(&load).await.unwrap();
    expect(&mut c, "+QUEUED\r\n").await;
    send(
        &mut c,
        &format!(
            "EVALSHA {sha} 1 schedule 1\nSCRIPT FLUSH\nEVALSHA {sha} 1 schedule 1\nPING\nEXEC"
        ),
    )
    .await;
    expect(&mut c, &format!("+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*6\r\n:1\r\n$40\r\n{sha}\r\n$3\r\ndue\r\n+OK\r\n-NOSCRIPT No matching script. Please use EVAL.\r\n+PONG\r\n")).await;
}

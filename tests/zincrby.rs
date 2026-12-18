use kiqme::{server::serve, store::Store};
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, DuplexStream},
    time::{Duration, sleep, timeout},
};

fn connect(store: &Store) -> DuplexStream {
    let (c, s) = io::duplex(4096);
    tokio::spawn(serve(s, Default::default(), 1, store.clone()));
    c
}
async fn args(c: &mut DuplexStream, args: &[&[u8]]) {
    let mut wire = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        wire.extend_from_slice(arg);
        wire.extend_from_slice(b"\r\n");
    }
    c.write_all(&wire).await.unwrap();
}
async fn send(c: &mut DuplexStream, commands: &str) {
    for command in commands.lines() {
        let parts: Vec<_> = command.split_whitespace().map(str::as_bytes).collect();
        args(c, &parts).await;
    }
}
async fn expect(c: &mut DuplexStream, wire: &[u8]) {
    let mut result = vec![0; wire.len()];
    timeout(Duration::from_secs(2), c.read_exact(&mut result))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, wire);
}
async fn resp3(c: &mut DuplexStream) {
    send(c, "HELLO 3\nPING").await;
    timeout(Duration::from_secs(2), async {
        let mut wire = vec![];
        while !wire.ends_with(b"+PONG\r\n") {
            wire.push(c.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn increments_create_members_reorder_scores_and_preserve_binary_members() {
    let mut c = connect(&Store::default());
    send(
        &mut c,
        "ZINCRBY z 1.5 a\nZINCRBY z -2 a\nZINCRBY z 0.5 b\nZRANGE z 0 -1 WITHSCORES\nZCARD z",
    )
    .await;
    expect(&mut c,b"$3\r\n1.5\r\n$4\r\n-0.5\r\n$3\r\n0.5\r\n*4\r\n$1\r\na\r\n$4\r\n-0.5\r\n$1\r\nb\r\n$3\r\n0.5\r\n:2\r\n").await;
    args(&mut c, &[b"ZINCRBY", b"z", b"2", b"\0\xff"]).await;
    expect(&mut c, b"$1\r\n2\r\n").await;
    send(&mut c, "ZINCRBY z 1 a\nZRANGE z 0 -1").await;
    expect(
        &mut c,
        b"$3\r\n0.5\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$2\r\n\0\xff\r\n",
    )
    .await;
}

#[tokio::test]
async fn invalid_increments_and_nan_results_leave_state_unchanged() {
    let mut c = connect(&Store::default());
    for value in ["nan", "bad", "1e999", "1e-999"] {
        send(
            &mut c,
            &format!("ZINCRBY missing {value} member\nEXISTS missing"),
        )
        .await;
        expect(&mut c, b"-ERR value is not a valid float\r\n:0\r\n").await;
    }
    send(&mut c,"SET wrong value\nZINCRBY wrong bad m\nZINCRBY wrong 1 m\nZINCRBY z +infinity m\nZINCRBY z -inf m\nZRANGE z 0 -1 WITHSCORES\nZINCRBY negative -0 m\nZRANGE negative 0 -1 WITHSCORES\nZADD huge 1e308 m\nZINCRBY huge 1e308 m").await;
    expect(&mut c,b"+OK\r\n-ERR value is not a valid float\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n$3\r\ninf\r\n-ERR resulting score is not a number (NaN)\r\n*2\r\n$1\r\nm\r\n$3\r\ninf\r\n$2\r\n-0\r\n*2\r\n$1\r\nm\r\n$1\r\n0\r\n:1\r\n$3\r\ninf\r\n").await;
}

#[tokio::test]
async fn resp3_transaction_results_and_queue_error_timing() {
    let mut c = connect(&Store::default());
    resp3(&mut c).await;
    send(
        &mut c,
        "MULTI\nZINCRBY z 1 a\nZINCRBY z bad a\nZINCRBY z 0.5 a\nEXEC\nMULTI\nZINCRBY z 1\nEXEC",
    )
    .await;
    expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n,1\r\n-ERR value is not a valid float\r\n,1.5\r\n+OK\r\n-ERR wrong number of arguments for 'zincrby' command\r\n-EXECABORT Transaction discarded because of previous errors.\r\n").await;
}

#[tokio::test]
async fn increments_preserve_expiry_and_database_isolation() {
    let mut c = connect(&Store::default());
    send(&mut c,"ZADD z 1 a\nPEXPIRE z 25\nZINCRBY z 2 a\nZINCRBY z 4 b\nSELECT 1\nZINCRBY z 10 a\nSELECT 0").await;
    expect(
        &mut c,
        b":1\r\n:1\r\n$1\r\n3\r\n$1\r\n4\r\n+OK\r\n$2\r\n10\r\n+OK\r\n",
    )
    .await;
    sleep(Duration::from_millis(40)).await;
    send(
        &mut c,
        "ZCARD z\nZINCRBY z 5 a\nTTL z\nSELECT 1\nZINCRBY z 1 a",
    )
    .await;
    expect(&mut c, b":0\r\n$1\r\n5\r\n:-1\r\n+OK\r\n$2\r\n11\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_score_increments_are_atomic() {
    let store = Store::default();
    let update = |mut c: DuplexStream| async move {
        send(&mut c, &"ZINCRBY z 1 member\n".repeat(100)).await;
        c.shutdown().await.unwrap();
        let mut replies = String::new();
        timeout(Duration::from_secs(2), c.read_to_string(&mut replies))
            .await
            .unwrap()
            .unwrap();
        replies
            .lines()
            .filter(|s| !s.starts_with('$'))
            .map(|s| s.parse::<i64>().unwrap())
            .collect::<Vec<_>>()
    };
    let (mut a, b) = tokio::join!(update(connect(&store)), update(connect(&store)));
    a.extend(b);
    a.sort_unstable();
    assert_eq!(a, (1..=200).collect::<Vec<_>>());
}

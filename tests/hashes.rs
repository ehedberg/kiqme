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
async fn hash_updates_reads_and_last_field_deletion() {
    let mut c = connect(&Store::default());
    send(&mut c, "HSET h a 1 b 2 a 3\nHSET h a 4\nHSETNX h a no\nHSETNX h c 5\nHMGET h b missing a b\nHGETALL h\nHLEN h\nHEXISTS h c\nHKEYS h\nHVALS h\nHMSET h a updated\nHDEL h a a b missing\nHGET h a\nHDEL h c\nTYPE h").await;
    expect(&mut c,b":2\r\n:0\r\n:0\r\n:1\r\n*4\r\n$1\r\n2\r\n$-1\r\n$1\r\n4\r\n$1\r\n2\r\n*6\r\n$1\r\na\r\n$1\r\n4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n5\r\n:3\r\n:1\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n*3\r\n$1\r\n4\r\n$1\r\n2\r\n$1\r\n5\r\n+OK\r\n:2\r\n$-1\r\n:1\r\n+none\r\n").await;
}

#[tokio::test]
async fn hashes_preserve_binary_fields_and_resp3_map_and_null_types() {
    let mut c = connect(&Store::default());
    resp3(&mut c).await;
    args(&mut c, &[b"HSET", b"h", b"", b"", b"\0\xff", b"a\r\nb"]).await;
    send(&mut c, "HGETALL h\nHMGET absent one two\nHGETALL absent\nHKEYS absent\nHLEN absent\nHEXISTS absent one\nHDEL absent one\nEXISTS absent").await;
    expect(&mut c,b":2\r\n%2\r\n$0\r\n\r\n$0\r\n\r\n$2\r\n\0\xff\r\n$4\r\na\r\nb\r\n*2\r\n_\r\n_\r\n%0\r\n*0\r\n:0\r\n:0\r\n:0\r\n:0\r\n").await;
}

#[tokio::test]
async fn hash_increments_validate_without_mutating_on_error() {
    let mut c = connect(&Store::default());
    send(&mut c, "HINCRBY missing f bad\nEXISTS missing\nHINCRBY h counter -2\nHINCRBY h counter 3\nHSET h max 9223372036854775807 min -9223372036854775808 bad 01\nHINCRBY h max 1\nHINCRBY h min -1\nHINCRBY h bad 0\nHMGET h max min bad counter\nHINCRBY h counter +1\nHGET h counter").await;
    expect(&mut c,b"-ERR value is not an integer or out of range\r\n:0\r\n:-2\r\n:1\r\n:3\r\n-ERR increment or decrement would overflow\r\n-ERR increment or decrement would overflow\r\n-ERR hash value is not an integer\r\n*4\r\n$19\r\n9223372036854775807\r\n$20\r\n-9223372036854775808\r\n$2\r\n01\r\n$1\r\n1\r\n-ERR value is not an integer or out of range\r\n$1\r\n1\r\n").await;
}

#[tokio::test]
async fn hash_expiry_and_database_isolation() {
    let mut c = connect(&Store::default());
    send(&mut c, "HSET h a 1\nPEXPIRE h 30\nHSET h b 2\nHINCRBY h a 1\nHSETNX h c 3\nHDEL h b\nTYPE h\nSELECT 1\nHGETALL h\nSELECT 0").await;
    expect(
        &mut c,
        b":1\r\n:1\r\n:1\r\n:2\r\n:1\r\n:1\r\n+hash\r\n+OK\r\n*0\r\n+OK\r\n",
    )
    .await;
    sleep(Duration::from_millis(50)).await;
    send(&mut c, "HLEN h\nPTTL h\nHGET h a\nHSETNX h a 9\nTTL h").await;
    expect(&mut c, b":0\r\n:-2\r\n$-1\r\n:1\r\n:-1\r\n").await;
}

#[tokio::test]
async fn hash_wrong_types_and_transaction_error_timing() {
    let mut c = connect(&Store::default());
    send(&mut c, "SET x string").await;
    expect(&mut c, b"+OK\r\n").await;
    for command in [
        "HSET x f v",
        "HSETNX x f v",
        "HMSET x f v",
        "HGET x f",
        "HMGET x f",
        "HGETALL x",
        "HLEN x",
        "HKEYS x",
        "HVALS x",
        "HEXISTS x f",
        "HDEL x f",
        "HINCRBY x f 1",
    ] {
        send(&mut c, command).await;
        expect(
            &mut c,
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        )
        .await;
    }
    send(&mut c, "HINCRBY x f bad\nMULTI\nHSET h a 1 b\nHSET h good yes\nHGET h good\nEXEC\nHGET h a\nMULTI\nHGET h\nEXEC\nHSET missing odd pair orphan\nEXISTS missing").await;
    expect(&mut c,b"-ERR value is not an integer or out of range\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n-ERR wrong number of arguments for 'hset' command\r\n:1\r\n$3\r\nyes\r\n$-1\r\n+OK\r\n-ERR wrong number of arguments for 'hget' command\r\n-EXECABORT Transaction discarded because of previous errors.\r\n-ERR wrong number of arguments for 'hset' command\r\n:0\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_hash_increments_are_atomic() {
    let store = Store::default();
    let update = |mut c: DuplexStream| async move {
        send(&mut c, &"HINCRBY h count 1\n".repeat(100)).await;
        c.shutdown().await.unwrap();
        let mut replies = String::new();
        timeout(Duration::from_secs(2), c.read_to_string(&mut replies))
            .await
            .unwrap()
            .unwrap();
        replies
            .lines()
            .map(|line| line.strip_prefix(':').unwrap().parse::<i64>().unwrap())
            .collect::<Vec<_>>()
    };
    let (mut a, b) = tokio::join!(update(connect(&store)), update(connect(&store)));
    a.extend(b);
    a.sort_unstable();
    assert_eq!(a, (1..=200).collect::<Vec<_>>());
}

#[tokio::test]
async fn hash_command_arity_errors_and_resp3_transaction_results() {
    let mut c = connect(&Store::default());
    for command in [
        "hset", "hmset", "hsetnx", "hincrby", "hget", "hmget", "hgetall", "hdel", "hlen",
        "hexists", "hkeys", "hvals",
    ] {
        send(&mut c, command).await;
        expect(
            &mut c,
            format!("-ERR wrong number of arguments for '{command}' command\r\n").as_bytes(),
        )
        .await;
    }
    resp3(&mut c).await;
    send(&mut c, "MULTI\nHSET process busy 1\nHINCRBY process busy 1\nHMGET process busy missing\nHGETALL process\nEXEC").await;
    expect(&mut c, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*4\r\n:1\r\n:2\r\n*2\r\n$1\r\n2\r\n_\r\n%1\r\n$4\r\nbusy\r\n$1\r\n2\r\n").await;
}

use kiqme::{server::serve, store::Store};
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, DuplexStream},
    time::{Duration, sleep, timeout},
};

fn connect(store: &Store) -> DuplexStream {
    let (client, server) = io::duplex(4096);
    tokio::spawn(serve(server, Default::default(), 1, store.clone()));
    client
}

async fn send(client: &mut DuplexStream, commands: &str) {
    let mut wire = String::new();
    for line in commands.lines() {
        let parts: Vec<_> = line.split_whitespace().collect();
        wire.push_str(&format!("*{}\r\n", parts.len()));
        for arg in parts {
            wire.push_str(&format!("${}\r\n{arg}\r\n", arg.len()));
        }
    }
    client.write_all(wire.as_bytes()).await.unwrap();
}

async fn expect(client: &mut DuplexStream, expected: &str) {
    let mut buf = vec![0; expected.len()];
    timeout(Duration::from_secs(2), client.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(String::from_utf8(buf).unwrap(), expected);
}

#[tokio::test]
async fn enqueue_wakes_worker_in_fifo_order() {
    let store = Store::default();
    let mut worker = connect(&store);
    let mut producer = connect(&store);
    send(
        &mut worker,
        "PING\nBRPOP queue:urgent queue:default 1\nPING",
    )
    .await;
    expect(&mut worker, "+PONG\r\n").await;
    send(
        &mut producer,
        "SADD queues default\nSADD queues default\nLPUSH queue:default a b",
    )
    .await;
    expect(&mut producer, ":1\r\n:0\r\n:2\r\n").await;
    expect(
        &mut worker,
        "*2\r\n$13\r\nqueue:default\r\n$1\r\na\r\n+PONG\r\n",
    )
    .await;
    send(
        &mut worker,
        "RPOP queue:default\nEXISTS queue:default\nBRPOP empty 0.01",
    )
    .await;
    expect(&mut worker, "$1\r\nb\r\n:0\r\n*-1\r\n").await;
}

#[tokio::test]
async fn expiration_and_db_isolation() {
    let mut c = connect(&Store::default());
    send(&mut c,"SET lock 1 NX EX 60\nSET lock 2 NX\nINCR lock\nEXPIRE lock 5 NX\nSELECT 5\nGET lock\nSELECT 0\nGET lock\nPEXPIRE lock 5").await;
    expect(
        &mut c,
        "+OK\r\n$-1\r\n:2\r\n:0\r\n+OK\r\n$-1\r\n+OK\r\n$1\r\n2\r\n:1\r\n",
    )
    .await;
    sleep(Duration::from_millis(15)).await;
    send(&mut c, "PTTL lock\nSET lock 3 NX\nTTL lock").await;
    expect(&mut c, ":-2\r\n+OK\r\n:-1\r\n").await;
}

#[tokio::test]
async fn list_ranges_removal_and_wrong_type() {
    let mut c = connect(&Store::default());
    send(
        &mut c,
        "RPUSH q a b a\nLREM q -1 a\nLINDEX q -1\nLRANGE q -9 -1\nGET q",
    )
    .await;
    expect(&mut c,":3\r\n:1\r\n$1\r\nb\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n").await;
}

#[tokio::test]
async fn disconnected_worker_stops_waiting() {
    let store = Store::default();
    let (mut client, server) = io::duplex(4096);
    let task = tokio::spawn(serve(server, Default::default(), 1, store.clone()));
    send(&mut client, "PING\nBRPOP q 0").await;
    expect(&mut client, "+PONG\r\n").await;
    drop(client);
    timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut producer = connect(&store);
    send(&mut producer, "LPUSH q job\nLLEN q").await;
    expect(&mut producer, ":1\r\n:1\r\n").await;
}

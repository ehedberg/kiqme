use kiqme::{server::serve, store::Store};
use std::collections::BTreeMap;
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, DuplexStream},
    task::JoinHandle,
    time::{Duration, sleep, timeout},
};
fn connect_task(store: &Store) -> (DuplexStream, JoinHandle<io::Result<()>>) {
    let (c, s) = io::duplex(4096);
    (
        c,
        tokio::spawn(serve(s, Default::default(), 1, store.clone())),
    )
}
fn connect(store: &Store) -> DuplexStream {
    connect_task(store).0
}
async fn send(c: &mut DuplexStream, commands: &str) {
    let mut wire = String::new();
    for line in commands.lines() {
        let a: Vec<_> = line.split_whitespace().collect();
        wire.push_str(&format!("*{}\r\n", a.len()));
        for v in a {
            wire.push_str(&format!("${}\r\n{v}\r\n", v.len()));
        }
    }
    c.write_all(wire.as_bytes()).await.unwrap();
}
async fn expect(c: &mut DuplexStream, wire: &str) {
    let mut result = vec![0; wire.len()];
    timeout(Duration::from_secs(2), c.read_exact(&mut result))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, wire.as_bytes());
}
async fn bulk(c: &mut DuplexStream) -> String {
    timeout(Duration::from_secs(2), async {
        let mut header = vec![];
        while !header.ends_with(b"\r\n") {
            header.push(c.read_u8().await.unwrap());
        }
        assert_eq!(header[0], b'$');
        let n = std::str::from_utf8(&header[1..header.len() - 2])
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut body = vec![0; n + 2];
        c.read_exact(&mut body).await.unwrap();
        assert_eq!(&body[n..], b"\r\n");
        body.truncate(n);
        String::from_utf8(body).unwrap()
    })
    .await
    .unwrap()
}
fn fields(body: &str) -> BTreeMap<&str, &str> {
    body.lines().filter_map(|l| l.split_once(':')).collect()
}
async fn info(c: &mut DuplexStream, command: &str) -> String {
    send(c, command).await;
    bulk(c).await
}

#[tokio::test]
async fn info_identifies_kiqme_and_returns_bulk_text_in_both_protocols() {
    let mut c = connect(&Store::default());
    let body = info(&mut c, "INFO").await;
    let f = fields(&body);
    assert_eq!(f["server_name"], "kiqme");
    assert_eq!(f["kiqme_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(f["redis_version"], "7.0.0");
    assert_eq!(
        f["kiqme_redis_version_purpose"],
        "sidekiq_minimum_version_check"
    );
    assert_eq!(f["maxmemory_policy"], "noeviction");
    assert_eq!(f["connected_clients"], "1");
    assert_eq!(f["uptime_in_days"], "0");
    assert_eq!(f["kiqme_persistence_enabled"], "0");
    send(&mut c, "HELLO 3\nPING").await;
    timeout(Duration::from_secs(2), async {
        let mut bytes = vec![];
        while !bytes.ends_with(b"+PONG\r\n") {
            bytes.push(c.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    let body = info(&mut c, "INFO server").await;
    assert!(body.starts_with("# Server\r\n"));
    assert_eq!(fields(&body)["server_name"], "kiqme");
    assert!(!body.contains("# Clients"));
}

#[tokio::test]
async fn info_sections_select_real_payload_keyspace_and_sampled_peak() {
    let mut c = connect(&Store::default());
    send(&mut c,"SET s abc\nHSET h f vv\nRPUSH l x yz\nSADD set a bb\nZADD z 1 m\nEXPIRE s 60\nSELECT 2\nSET other xyz").await;
    expect(
        &mut c,
        "+OK\r\n:1\r\n:2\r\n:2\r\n:1\r\n:1\r\n+OK\r\n+OK\r\n",
    )
    .await;
    let body = info(&mut c, "INFO MeMoRy KEYSPACE").await;
    let f = fields(&body);
    assert_eq!(f["used_memory"], "36");
    assert_eq!(f["used_memory_peak"], "36");
    assert_eq!(f["kiqme_memory_measurement"], "logical_payload_bytes");
    assert!(f["db0"].starts_with("keys=5,expires=1,avg_ttl="));
    assert_eq!(f["db2"], "keys=1,expires=0,avg_ttl=0");
    assert!(!body.contains("# Server"));
    send(&mut c, "FLUSHDB\nSELECT 0\nFLUSHDB").await;
    expect(&mut c, "+OK\r\n+OK\r\n+OK\r\n").await;
    let body = info(&mut c, "INFO memory").await;
    let f = fields(&body);
    assert_eq!(f["used_memory"], "0");
    assert_eq!(f["used_memory_peak"], "36");
    assert_eq!(info(&mut c, "INFO unknown-section").await, "");
    assert!(info(&mut c, "INFO ALL").await.contains("# Keyspace\r\n"));
    assert!(info(&mut c, "INFO DEFAULT").await.contains("# Server\r\n"));
}

#[tokio::test]
async fn client_counts_follow_connections_eof_and_cancelled_blocking_tasks() {
    let store = Store::default();
    let mut observer = connect(&store);
    let (mut b, task) = connect_task(&store);
    send(&mut b, "PING").await;
    expect(&mut b, "+PONG\r\n").await;
    assert_eq!(
        fields(&info(&mut observer, "INFO clients").await)["connected_clients"],
        "2"
    );
    b.shutdown().await.unwrap();
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        fields(&info(&mut observer, "INFO clients").await)["connected_clients"],
        "1"
    );
    let (mut blocked, task) = connect_task(&store);
    send(&mut blocked, "PING\nBRPOP empty 0").await;
    expect(&mut blocked, "+PONG\r\n").await;
    assert_eq!(
        fields(&info(&mut observer, "INFO clients").await)["connected_clients"],
        "2"
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        fields(&info(&mut observer, "INFO clients stats").await)["connected_clients"],
        "1"
    );
    assert_eq!(
        fields(&info(&mut observer, "INFO stats").await)["total_connections_received"],
        "3"
    );
}

#[tokio::test]
async fn info_in_exec_sees_prior_writes_and_expired_keys_are_excluded() {
    let mut c = connect(&Store::default());
    send(&mut c, "SET expired payload PX 1").await;
    expect(&mut c, "+OK\r\n").await;
    sleep(Duration::from_millis(10)).await;
    assert_eq!(info(&mut c, "INFO keyspace").await, "# Keyspace\r\n");
    send(&mut c, "MULTI\nSET x value\nINFO keyspace\nEXEC").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n").await;
    assert_eq!(
        bulk(&mut c).await,
        "# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0\r\n"
    );
}

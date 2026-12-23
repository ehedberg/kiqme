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
async fn info_sections_separate_heap_and_dataset_memory() {
    let mut c = connect(&Store::default());
    send(&mut c,"SET s abc\nHSET h f vv\nRPUSH l x yz\nSADD set a bb\nZADD z 1 m\nEXPIRE s 60\nSELECT 2\nSET other xyz").await;
    expect(
        &mut c,
        "+OK\r\n:1\r\n:2\r\n:2\r\n:1\r\n:1\r\n+OK\r\n+OK\r\n",
    )
    .await;
    let body = info(&mut c, "INFO MeMoRy KEYSPACE").await;
    let f = fields(&body);
    assert_eq!(f["kiqme_dataset_logical_bytes"], "36");
    assert_eq!(f["kiqme_dataset_logical_peak_bytes"], "36");
    assert!(f["kiqme_memory_measurement"].starts_with("global_allocator_"));
    let allocated: u64 = f["used_memory"].parse().unwrap();
    let peak: u64 = f["used_memory_peak"].parse().unwrap();
    assert!(allocated > 36);
    assert!(peak >= allocated);
    assert_eq!(f["allocator_allocated"], f["used_memory"]);
    assert_eq!(f["kiqme_memory_peak_tracking"], "allocator_events");
    #[cfg(target_os = "linux")]
    {
        let rss: u64 = f["used_memory_rss"].parse().unwrap();
        let rss_peak: u64 = f["kiqme_used_memory_rss_peak"].parse().unwrap();
        assert!(rss > 0 && rss_peak >= rss);
        assert_eq!(f["kiqme_rss_peak_tracking"], "os_high_water_mark");
    }
    assert!(f["db0"].starts_with("keys=5,expires=1,avg_ttl="));
    assert_eq!(f["db2"], "keys=1,expires=0,avg_ttl=0");
    assert!(!body.contains("# Server"));
    send(&mut c, "FLUSHDB\nSELECT 0\nFLUSHDB").await;
    expect(&mut c, "+OK\r\n+OK\r\n+OK\r\n").await;
    let body = info(&mut c, "INFO memory").await;
    let f = fields(&body);
    assert_eq!(f["kiqme_dataset_logical_bytes"], "0");
    assert_eq!(f["kiqme_dataset_logical_peak_bytes"], "36");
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

fn metric(store: &Store, name: &str) -> f64 {
    metric_value(&store.prometheus_metrics(), name)
}

fn metric_value(text: &str, name: &str) -> f64 {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("missing metric {name}"))
        .parse()
        .unwrap()
}

#[tokio::test]
async fn prometheus_and_info_share_requests_errors_and_dataset_samples() {
    for persistent in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let store = if persistent {
            Store::open(temp.path().join("metrics.redb")).unwrap()
        } else {
            Store::default()
        };
        let mut c = connect(&store);
        send(
            &mut c,
            "PING\nSET secret-key secret-value\nINCR secret-key\nUNKNOWN-secret-command secret-argument",
        )
        .await;
        expect(&mut c, "+PONG\r\n+OK\r\n-ERR value is not an integer or out of range\r\n-ERR unknown command or wrong number of arguments\r\n").await;
        assert_eq!(metric(&store, "kiqme_commands_processed_total"), 4.);
        assert_eq!(metric(&store, "kiqme_request_errors_total"), 2.);
        assert_eq!(
            metric(&store, "kiqme_requests_total{command=\"UNKNOWN\"}"),
            1.
        );
        let stats = info(&mut c, "INFO stats").await;
        assert_eq!(fields(&stats)["total_commands_processed"], "4");
        assert_eq!(fields(&stats)["total_error_replies"], "2");
        // Narrow INFO and HTTP exposition do not sample or scan the dataset.
        assert_eq!(
            metric(&store, "kiqme_keyspace_sample_timestamp_seconds"),
            0.
        );
        store.sample_metrics().unwrap();
        assert_eq!(metric(&store, "kiqme_dataset_logical_bytes"), 22.);
        assert_eq!(metric(&store, "kiqme_keys"), 1.);
        assert!(metric(&store, "kiqme_keyspace_sample_timestamp_seconds") > 0.);
        let memory = info(&mut c, "INFO memory").await;
        assert_eq!(fields(&memory)["kiqme_dataset_logical_bytes"], "22");
        let text = store.prometheus_metrics();
        assert!(!text.contains("secret"));
        assert_eq!(metric(&store, "kiqme_connected_clients"), 1.);
        assert_eq!(
            metric(&store, "kiqme_persistence_enabled"),
            f64::from(persistent)
        );
        if persistent {
            assert!(metric(&store, "kiqme_commits_total") >= 1.);
        }
        send(&mut c, "HELLO 3\nPING").await;
        timeout(Duration::from_secs(2), async {
            let mut bytes = vec![];
            while !bytes.ends_with(b"+PONG\r\n") {
                bytes.push(c.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        assert!(fields(&info(&mut c, "INFO stats").await).contains_key("total_commands_processed"));
    }
}

#[tokio::test]
async fn transactions_and_protocol_errors_have_explicit_request_accounting() {
    let store = Store::default();
    let mut c = connect(&store);
    send(&mut c, "MULTI\nSET k value\nINCR k\nEXEC").await;
    expect(&mut c, "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n-ERR value is not an integer or out of range\r\n").await;
    assert_eq!(metric(&store, "kiqme_commands_processed_total"), 4.);
    // EXEC child errors don't count as top-level request errors.
    assert_eq!(metric(&store, "kiqme_request_errors_total"), 0.);
    assert_eq!(metric(&store, "kiqme_error_replies_total"), 1.);
    assert_eq!(metric(&store, "kiqme_requests_total{command=\"SET\"}"), 1.);
    c.write_all(b"invalid\r\n").await.unwrap();
    let mut bytes = vec![];
    timeout(Duration::from_secs(2), c.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert!(bytes.starts_with(b"-ERR Protocol error:"));
    assert_eq!(metric(&store, "kiqme_protocol_errors_total"), 1.);
    assert_eq!(metric(&store, "kiqme_error_replies_total"), 2.);
    assert_eq!(metric(&store, "kiqme_connected_clients"), 0.);
}

#[tokio::test]
async fn producer_wait_is_separate_and_disconnect_releases_blocked_gauge() {
    let store = Store::default();
    store.set_slow_operation_ms(1_000);
    let (mut c, task) = connect_task(&store);
    send(&mut c, "BRPOP empty 0").await;
    timeout(Duration::from_secs(2), async {
        while metric(&store, "kiqme_blocked_clients") == 0. {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    sleep(Duration::from_millis(30)).await;
    c.shutdown().await.unwrap();
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(metric(&store, "kiqme_blocked_clients"), 0.);
    assert_eq!(metric(&store, "kiqme_blocking_cancellations_total"), 1.);
    assert_eq!(
        metric(&store, "kiqme_requests_total{command=\"BRPOP\"}"),
        1.
    );
    let wait = metric(&store, "kiqme_blocking_wait_seconds_sum");
    assert!(wait >= 0.025);
    assert!(
        metric(
            &store,
            "kiqme_request_execution_seconds_sum{command=\"BRPOP\"}"
        ) < wait
    );
    assert_eq!(metric(&store, "kiqme_slow_operations_total"), 0.);
}

#[tokio::test]
async fn reclamation_updates_logical_bytes_and_retains_peak() {
    let store = Store::default();
    let mut c = connect(&store);
    send(&mut c, "SET k value PX 10").await;
    expect(&mut c, "+OK\r\n").await;
    store.sample_metrics().unwrap();
    assert_eq!(metric(&store, "kiqme_expiring_keys"), 1.);
    sleep(Duration::from_millis(20)).await;
    store.purge().unwrap();
    store.sample_metrics().unwrap();
    assert_eq!(metric(&store, "kiqme_keys"), 0.);
    assert_eq!(metric(&store, "kiqme_dataset_logical_bytes"), 0.);
    assert_eq!(metric(&store, "kiqme_dataset_logical_peak_bytes"), 6.);
}

#[tokio::test]
async fn network_counters_measure_wire_bytes() {
    let store = Store::default();
    let mut c = connect(&store);
    send(&mut c, "PING").await;
    expect(&mut c, "+PONG\r\n").await;
    assert_eq!(metric(&store, "kiqme_network_input_bytes_total"), 14.);
    assert_eq!(metric(&store, "kiqme_network_output_bytes_total"), 7.);
}

#[tokio::test]
async fn drained_queue_retains_peaks_without_any_monitoring_during_the_workload() {
    for persistent in [false, true] {
        for resp3 in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let store = if persistent {
                Store::open(temp.path().join("queue.redb")).unwrap()
            } else {
                Store::default()
            };
            let mut c = connect(&store);
            if resp3 {
                send(&mut c, "HELLO 3\nPING").await;
                timeout(Duration::from_secs(2), async {
                    let mut bytes = vec![];
                    while !bytes.ends_with(b"+PONG\r\n") {
                        bytes.push(c.read_u8().await.unwrap());
                    }
                })
                .await
                .unwrap();
            }
            send(&mut c, "SADD queues default").await;
            expect(&mut c, ":1\r\n").await;
            let value = "x".repeat(1024);
            let values = vec![value.as_str(); 64].join(" ");
            send(&mut c, &format!("RPUSH queue:default {values}")).await;
            expect(&mut c, ":64\r\n").await;
            for _ in 0..64 {
                send(&mut c, "RPOP queue:default").await;
                assert_eq!(bulk(&mut c).await.len(), 1024);
            }
            // This is the first memory observation, after the entire queue drained.
            let body = info(&mut c, "INFO memory").await;
            let f = fields(&body);
            assert_eq!(f["kiqme_dataset_logical_bytes"], "13");
            assert_eq!(
                f["kiqme_dataset_logical_peak_bytes"],
                (13 + 13 + 64 * 1024).to_string()
            );
            assert!(f["used_memory"].parse::<u64>().unwrap() > 13);
            assert!(f["used_memory_peak"].parse::<u64>().unwrap() >= 64 * 1024);
            assert_eq!(
                metric(&store, "kiqme_dataset_logical_peak_bytes"),
                f["kiqme_dataset_logical_peak_bytes"]
                    .parse::<f64>()
                    .unwrap()
            );
            assert!(metric(&store, "kiqme_allocator_allocated_bytes") > 13.);
            assert!(metric(&store, "kiqme_allocator_allocated_peak_bytes") >= 64. * 1024.);
            // INFO memory needs no dataset walk to maintain either logical value.
            assert_eq!(
                metric(&store, "kiqme_keyspace_sample_timestamp_seconds"),
                0.
            );
        }
    }
}

#[tokio::test]
async fn incremental_logical_accounting_handles_collection_updates_and_reopen() {
    for persistent in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("collections.redb");
        let store = if persistent {
            Store::open(&path).unwrap()
        } else {
            Store::default()
        };
        let (mut c, task) = connect_task(&store);
        for (command, reply, bytes) in [
            ("HSET h a x b yz", ":2\r\n", 6.),
            ("HSET h a longer", ":0\r\n", 11.),
            ("HSETNX h a z", ":0\r\n", 11.),
            ("HDEL h b", ":1\r\n", 8.),
            ("HSET h a 99", ":0\r\n", 4.),
            ("HINCRBY h a 1", ":100\r\n", 5.),
            ("SADD s a bb a", ":2\r\n", 9.),
            ("SREM s a", ":1\r\n", 8.),
            ("ZADD z 1 a 2 bb", ":2\r\n", 28.),
            ("ZADD z 3 a", ":0\r\n", 28.),
            ("ZINCRBY z 1 a", "$1\r\n4\r\n", 28.),
            ("ZREM z bb", ":1\r\n", 18.),
            ("ZREMRANGEBYSCORE z -inf +inf", ":1\r\n", 8.),
            ("RPUSH l x yy x", ":3\r\n", 13.),
            ("LREM l 0 x", ":2\r\n", 11.),
            ("SET l overwrite", "+OK\r\n", 18.),
            ("MSET l a l bb t ccc", "+OK\r\n", 15.),
            ("DEL l t", ":2\r\n", 8.),
            ("BITFIELD bits SET u8 8 255", "*1\r\n:0\r\n", 14.),
            ("SELECT 2", "+OK\r\n", 14.),
            ("SET other xyz", "+OK\r\n", 22.),
            ("FLUSHDB", "+OK\r\n", 14.),
            ("SELECT 0", "+OK\r\n", 14.),
        ] {
            send(&mut c, command).await;
            expect(&mut c, reply).await;
            assert_eq!(
                metric(&store, "kiqme_dataset_logical_bytes"),
                bytes,
                "{command}"
            );
        }
        assert_eq!(metric(&store, "kiqme_dataset_logical_peak_bytes"), 28.);
        c.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
        if persistent {
            drop(store);
            let store = Store::open(&path).unwrap();
            assert_eq!(metric(&store, "kiqme_dataset_logical_bytes"), 14.);
            let mut c = connect(&store);
            send(&mut c, "HDEL h a\nSREM s bb\nDEL bits").await;
            expect(&mut c, ":1\r\n:1\r\n:1\r\n").await;
            assert_eq!(metric(&store, "kiqme_dataset_logical_bytes"), 0.);
            assert_eq!(metric(&store, "kiqme_dataset_logical_peak_bytes"), 14.);
        }
    }
}

#[tokio::test]
async fn early_socket_and_pending_pop_follow_shared_telemetry_after_cutover() {
    use kiqme::{server::serve_until_shutdown, store::RecoveryCoordinator};
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("journal");
    let route = RecoveryCoordinator::loading(&journal).unwrap();
    let (mut client, server) = io::duplex(4096);
    let task = tokio::spawn(serve_until_shutdown(
        server,
        Default::default(),
        1,
        route.clone(),
        Default::default(),
        Default::default(),
    ));
    send(&mut client, "PING\nSADD queues q\nBRPOP queue:q 0").await;
    expect(&mut client, "+PONG\r\n:1\r\n").await;
    let owner = route
        .open_primary(dir.path().join("primary"), Store::DEFAULT_CACHE_BYTES)
        .unwrap();
    let snapshot = owner.diagnostics().prometheus_metrics();
    assert_eq!(metric_value(&snapshot, "kiqme_connected_clients"), 1.);
    assert_eq!(
        metric_value(&snapshot, "kiqme_requests_total{command=\"SADD\"}"),
        1.
    );
    let bytes = metric_value(&snapshot, "kiqme_network_input_bytes_total");
    assert!(bytes > 0.);
    let primary = owner.recover().unwrap();
    // An indefinitely blocked client must not keep the journal file locked.
    drop(RecoveryCoordinator::loading(&journal).unwrap());
    let mut producer = connect(&primary);
    send(&mut producer, "LPUSH queue:q x").await;
    expect(&mut producer, ":1\r\n").await;
    expect(&mut client, "*2\r\n$7\r\nqueue:q\r\n$1\r\nx\r\n").await;
    assert_eq!(
        fields(&info(&mut client, "INFO clients").await)["connected_clients"],
        "2"
    );
    let before = metric(&primary, "kiqme_network_input_bytes_total");
    assert!(before > bytes);
    send(&mut client, "PING").await;
    expect(&mut client, "+PONG\r\n").await;
    assert_eq!(
        metric(&primary, "kiqme_network_input_bytes_total"),
        before + 14.
    );
    assert_eq!(
        metric(&primary, "kiqme_requests_total{command=\"BRPOP\"}"),
        1.
    );
    assert_eq!(metric(&primary, "kiqme_blocked_clients"), 0.);
    drop(client);
    task.await.unwrap().unwrap();
    assert_eq!(metric(&primary, "kiqme_connected_clients"), 1.);
}

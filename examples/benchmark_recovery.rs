//! Usage and measurement details in docs/recovery-benchmark.md.
use kiqme::{
    server::serve_until_shutdown,
    store::{RecoveryCoordinator, Store},
};
use std::{
    io::{BufRead, BufReader, Write},
    net::TcpStream,
    thread,
    time::{Duration, Instant},
};
use tokio::net::TcpListener;

const ADD: &str = "*3\r\n$4\r\nSADD\r\n$6\r\nqueues\r\n$1\r\nq\r\n";
const LEN: &str = "*2\r\n$4\r\nLLEN\r\n$7\r\nqueue:q\r\n";

fn push(i: usize) -> String {
    let job = format!(
        r#"{{"class":"Bench","queue":"q","jid":"{i:024x}","args":["{}"]}}"#,
        "x".repeat(438)
    );
    format!(
        "*3\r\n$5\r\nLPUSH\r\n$7\r\nqueue:q\r\n${}\r\n{job}\r\n",
        job.len()
    )
}

// Bulk seed a disposable v1 journal. Timed appends always go through the server.
fn seed(path: &std::path::Path, jobs: usize) {
    drop(RecoveryCoordinator::loading(path).unwrap());
    let journal = redb::Database::create(path).unwrap();
    let tx = journal.begin_write().unwrap();
    {
        let table: redb::TableDefinition<u64, &[u8]> =
            redb::TableDefinition::new("kiqme_ingress_v2");
        let mut log = tx.open_table(table).unwrap();
        for i in 0..jobs {
            let seq = 2 * i as u64;
            log.insert(seq + 1, format!("\0{ADD}").as_bytes()).unwrap();
            log.insert(seq + 2, format!("\0{}", push(i)).as_bytes())
                .unwrap();
        }
    }
    tx.commit().unwrap();
}

struct Client(BufReader<TcpStream>);
impl Client {
    fn reply(&mut self) -> usize {
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        line.trim().strip_prefix(':').unwrap().parse().unwrap()
    }
    fn heartbeat(&mut self) {
        const KEY: &str = "bench:1:0123456789ab";
        let mut wire = Vec::new();
        for args in [
            vec!["MULTI"],
            vec!["SADD", "processes", KEY],
            vec!["EXISTS", KEY],
            vec!["HSET", KEY, "busy", "0"],
            vec!["EXPIRE", KEY, "60"],
            vec!["RPOP", "bench:1:0123456789ab-signals"],
            vec!["EXEC"],
        ] {
            use kiqme::resp::{Protocol, Reply};
            Reply::Array(args.iter().map(|v| Reply::Bulk(v.as_bytes())).collect())
                .encode(Protocol::V2, &mut wire)
                .unwrap();
        }
        self.0.get_mut().write_all(&wire).unwrap();
        for expected in [
            "+OK", "+QUEUED", "+QUEUED", "+QUEUED", "+QUEUED", "+QUEUED", "*5", ":1", ":0", ":1",
            ":1", "$-1",
        ] {
            let mut line = String::new();
            self.0.read_line(&mut line).unwrap();
            assert_eq!(line.trim(), expected);
        }
    }
    fn len(&mut self) -> usize {
        self.0.get_mut().write_all(LEN.as_bytes()).unwrap();
        self.reply()
    }
}

async fn connect(store: &RecoveryCoordinator, n: usize) -> Vec<Client> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut clients = Vec::new();
    for i in 0..n {
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_nodelay(true).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        server.set_nodelay(true).unwrap();
        tokio::spawn(serve_until_shutdown(
            server,
            Default::default(),
            i as i64,
            store.clone(),
            Default::default(),
            Default::default(),
        ));
        clients.push(Client(BufReader::new(client)));
    }
    clients
}

fn percentile(values: &mut [Duration], pct: usize) -> f64 {
    values.sort_unstable();
    values[(values.len() * pct).div_ceil(100) - 1].as_secs_f64() * 1000.
}

struct Sample {
    sent: Instant,
    ack: Instant,
    due: Instant,
}

fn cutover_samples(rows: &[Sample], ready: Instant) -> (Vec<Duration>, Vec<Duration>) {
    let mut during = Vec::new();
    let mut crossing = Vec::new();
    for row in rows.iter().filter(|sample| sample.sent < ready) {
        let latency = row.ack - row.sent;
        during.push(latency);
        if row.ack >= ready {
            crossing.push(latency);
        }
    }
    (during, crossing)
}

fn tails(samples: &mut [Duration]) -> (f64, f64) {
    if samples.is_empty() {
        (0., 0.)
    } else {
        (percentile(samples, 95), percentile(samples, 99))
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert!(
        matches!(args.len(), 5 | 6),
        "usage: benchmark_recovery <normal|journal|replay|enqueue|full> <jobs/sec> <seconds> <seed jobs> [clients]"
    );
    let clients: usize = args.get(5).map_or(16, |n| n.parse().unwrap());
    assert!(clients > 0);
    let mode = args[1].as_str();
    let rate: usize = args[2].parse().unwrap();
    let seconds: usize = args[3].parse().unwrap();
    let seed_jobs: usize = args[4].parse().unwrap();
    assert!(rate > 0 && seconds > 0);
    assert!(
        mode != "normal" || seed_jobs == 0,
        "normal mode starts empty"
    );
    let dir = tempfile::tempdir_in("target").unwrap();
    let data = dir.path().join("primary");
    let (store, probe, mut owner) = match mode {
        "normal" => {
            let primary = Store::open(data).unwrap();
            (
                RecoveryCoordinator::from(primary.clone()),
                primary.diagnostics(),
                None,
            )
        }
        "enqueue" | "full" => {
            let path = dir.path().join("primary.ingress");
            seed(&path, seed_jobs);
            let route = RecoveryCoordinator::paired(&data, mode == "full").unwrap();
            let primary = route
                .open_primary(data, Store::DEFAULT_CACHE_BYTES)
                .unwrap();
            (route, primary.diagnostics(), Some(primary))
        }
        "replay" | "journal" => {
            let path = dir.path().join("journal");
            seed(&path, seed_jobs);
            let route = RecoveryCoordinator::loading(&path).unwrap();
            let primary = route
                .open_primary(data, Store::DEFAULT_CACHE_BYTES)
                .unwrap();
            (route, primary.diagnostics(), Some(primary))
        }
        _ => panic!("normal | journal | replay | enqueue | full"),
    };
    assert_eq!(probe.list_len(0, b"queue:q").unwrap(), 0);
    let connections = connect(&store, clients).await;
    let mut heartbeat = if matches!(mode, "enqueue" | "full") {
        connect(&store, 1).await.pop()
    } else {
        None
    };
    let start = Instant::now() + Duration::from_millis(100);
    let end = start + Duration::from_secs(seconds as u64);
    let workers: Vec<_> = connections
        .into_iter()
        .enumerate()
        .map(|(id, mut client)| {
            thread::spawn(move || {
                let mut samples = Vec::new();
                for i in (id..seconds * rate).step_by(clients) {
                    let due = start + Duration::from_secs_f64(i as f64 / rate as f64);
                    let wire = format!("{ADD}{}", push(seed_jobs + i));
                    thread::sleep(due.saturating_duration_since(Instant::now()));
                    let sent = Instant::now();
                    if sent >= end {
                        break;
                    }
                    client.0.get_mut().write_all(wire.as_bytes()).unwrap();
                    client.reply();
                    client.reply();
                    let ack = Instant::now();
                    samples.push(Sample { sent, ack, due });
                }
                samples
            })
        })
        .collect();
    thread::sleep(start.saturating_duration_since(Instant::now()));
    let recovery = matches!(mode, "replay" | "enqueue" | "full").then(|| {
        let source = store.clone();
        let target = owner.take().unwrap();
        thread::spawn(move || {
            target.recover().unwrap();
            source.published_at().unwrap() - start
        })
    });
    // Keep the sampling window independent of how long publication takes.
    let first_beat = heartbeat.take().map(|mut client| {
        let source = store.clone();
        let gated = mode == "enqueue";
        thread::spawn(move || {
            while gated && source.published_at().is_none() {
                thread::sleep(Duration::from_millis(1));
            }
            client.heartbeat();
            start.elapsed()
        })
    });
    thread::sleep(end.saturating_duration_since(Instant::now()));
    // The private probe counts committed LPUSHes without giving producers
    // access to the primary before the journal is empty.
    let applied = probe.list_len(0, b"queue:q").unwrap();
    let elapsed = start.elapsed().as_secs_f64();
    let rows: Vec<_> = workers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    let acked = rows.iter().filter(|r| r.ack <= end).count();
    let ready = recovery.map(|r| r.join().unwrap()).unwrap_or_default();
    if let Some(task) = first_beat {
        let beat = task.join().unwrap();
        let first = rows.iter().map(|r| r.ack).min().unwrap() - start;
        eprintln!("{mode} first enqueue {first:?}, first heartbeat {beat:?}");
    }
    let mut wire: Vec<_> = rows.iter().map(|r| r.ack - r.sent).collect();
    let mut scheduled: Vec<_> = rows.iter().map(|r| r.ack - r.due).collect();
    let (mut during, mut crossing) = cutover_samples(&rows, start + ready);
    let (during95, during99) = tails(&mut during);
    let (cross95, cross99) = tails(&mut crossing);
    let ready = ready.as_secs_f64();
    if mode == "journal" {
        owner.unwrap().recover().unwrap();
    }
    assert_eq!(
        connect(&store, 1).await.pop().unwrap().len(),
        rows.len() + if mode == "normal" { 0 } else { seed_jobs }
    );
    println!(
        "{mode},{rate},{seconds},{seed_jobs},{acked},{:.2},{applied},{elapsed:.4},{:.2},{:.3},{:.3},{:.3},{:.3},{ready:.3},{clients},{},{},{during95:.3},{during99:.3},{},{cross95:.3},{cross99:.3}",
        acked as f64 / seconds as f64,
        applied as f64 / elapsed,
        percentile(&mut wire, 95),
        percentile(&mut wire, 99),
        percentile(&mut scheduled, 95),
        percentile(&mut scheduled, 99),
        rows.len(),
        during.len(),
        crossing.len()
    );
}

#[test]
fn crossing_requests_contribute_to_recovery_latency() {
    let t = Instant::now();
    let ms = Duration::from_millis;
    let sample = |send, ack| Sample {
        sent: t + ms(send),
        ack: t + ms(ack),
        due: t + ms(send),
    };
    let rows = [sample(0, 2), sample(1, 10), sample(2, 100), sample(10, 120)];
    let (mut during, crossing) = cutover_samples(&rows, t + ms(10));
    assert_eq!(during, [ms(2), ms(9), ms(98)]);
    assert_eq!(crossing, [ms(9), ms(98)]);
    assert_eq!(tails(&mut during), (98., 98.));
}

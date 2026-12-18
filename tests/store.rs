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

#[tokio::test]
async fn sorted_set_updates_ranges_and_removals() {
    let mut c = connect(&Store::default());
    send(&mut c, "ZADD z 2 b 1 c 1 a\nZADD z 3 b\nZCARD z\nZRANGE z 0 -1 WITHSCORES\nZRANGE z 0 1 REV\nZRANGE z (1 +inf BYSCORE LIMIT 0 1\nZREM z c c\nZPOPMIN z 2\nTYPE z").await;
    expect(&mut c, ":3\r\n:0\r\n:3\r\n*6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nc\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n3\r\n*2\r\n$1\r\nb\r\n$1\r\nc\r\n*1\r\n$1\r\nb\r\n:1\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n3\r\n+none\r\n").await;
}

#[tokio::test]
async fn sorted_set_errors_expiry_and_conditions() {
    let mut c = connect(&Store::default());
    send(&mut c, "ZADD z 1 a nan b\nEXISTS z\nZADD z XX 1 a\nEXISTS z\nZADD z 1 a\nZADD z NX 2 a\nZADD z XX CH 2 a\nPEXPIRE z 5\nZADD z 3 b").await;
    expect(
        &mut c,
        "-ERR value is not a valid float\r\n:0\r\n:0\r\n:0\r\n:1\r\n:0\r\n:1\r\n:1\r\n:1\r\n",
    )
    .await;
    sleep(Duration::from_millis(15)).await;
    send(&mut c, "ZCARD z\nZADD z 1 a 2 b 3 c\nZREMRANGEBYSCORE z (1 2\nZREMRANGEBYRANK z -1 -1\nZRANGE z 0 -1\nSET wrong x\nZCARD wrong\nZRANGE z x 1\nZPOPMIN z -1").await;
    expect(&mut c, ":0\r\n:3\r\n:1\r\n:1\r\n*1\r\n$1\r\na\r\n+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n-ERR value is not an integer or out of range\r\n-ERR value is not an integer or out of range\r\n").await;
}

#[tokio::test]
async fn sorted_set_resp3_scores() {
    let mut c = connect(&Store::default());
    send(&mut c, "HELLO 3\nPING").await;
    // Consume HELLO without coupling this test to its metadata.
    let mut hello = Vec::new();
    loop {
        let byte = c.read_u8().await.unwrap();
        hello.push(byte);
        if hello.ends_with(b"+PONG\r\n") {
            break;
        }
    }
    send(
        &mut c,
        "ZADD z -0 a +inf b\nZRANGE z 0 -1 WITHSCORES\nZPOPMIN z\nZPOPMIN missing",
    )
    .await;
    expect(&mut c, ":2\r\n*2\r\n*2\r\n$1\r\na\r\n,0\r\n*2\r\n$1\r\nb\r\n,inf\r\n*1\r\n*2\r\n$1\r\na\r\n,0\r\n*0\r\n").await;
}

const SCHEDULER_SCRIPT: &[u8] = include_bytes!("../scripts/sidekiq_zpopbyscore.lua");
const SCHEDULER_SHA: &str = "000a4c2f82df69db1780053377a2c9b0741570e0";
const NOSCRIPT: &str = "-NOSCRIPT No matching script. Please use EVAL.\r\n";

const LEGACY_SCRIPT: &[u8] = include_bytes!("../scripts/sidekiq_zpopbyscore_legacy.lua");
const LEGACY_SHA: &str = "f4a8a5467f9f4697a26fdfb839476b9ee52e897c";
async fn load_scheduler(c: &mut DuplexStream) {
    load_script(c, SCHEDULER_SCRIPT, SCHEDULER_SHA).await;
}
async fn load_script(c: &mut DuplexStream, source: &[u8], sha: &str) {
    let mut wire = b"*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n".to_vec();
    wire.extend_from_slice(format!("${}\r\n", source.len()).as_bytes());
    wire.extend_from_slice(source);
    wire.extend_from_slice(b"\r\n");
    c.write_all(&wire).await.unwrap();
    expect(c, &format!("$40\r\n{sha}\r\n")).await;
}

#[tokio::test]
async fn script_cache_is_shared_and_survives_flushdb() {
    let store = Store::default();
    let mut a = connect(&store);
    let mut b = connect(&store);
    send(&mut a, &format!("EVALSHA {SCHEDULER_SHA} 1 schedule 10")).await;
    expect(&mut a, NOSCRIPT).await;
    load_scheduler(&mut a).await;
    load_scheduler(&mut a).await; // Loading is idempotent.
    send(&mut b, &format!("SELECT 1\nSCRIPT EXISTS {SCHEDULER_SHA} unknown\nZADD schedule 10 due 11 future\nEVALSHA {SCHEDULER_SHA} 1 schedule 10\nZCARD schedule\nFLUSHDB\nSCRIPT EXISTS {SCHEDULER_SHA}\nSCRIPT FLUSH ASYNC")).await;
    expect(
        &mut b,
        "+OK\r\n*2\r\n:1\r\n:0\r\n:2\r\n$3\r\ndue\r\n:1\r\n+OK\r\n*1\r\n:1\r\n+OK\r\n",
    )
    .await;
    send(
        &mut a,
        &format!("SCRIPT EXISTS {SCHEDULER_SHA}\nEVALSHA {SCHEDULER_SHA} 1 schedule 10"),
    )
    .await;
    expect(&mut a, &format!("*1\r\n:0\r\n{NOSCRIPT}")).await;
    load_scheduler(&mut a).await;
    send(&mut a, &format!("ZADD schedule 10 last\nEVALSHA {SCHEDULER_SHA} 1 schedule 10\nTYPE schedule\nSCRIPT FLUSH SYNC")).await;
    expect(&mut a, ":1\r\n$4\r\nlast\r\n+none\r\n+OK\r\n").await;
    // A separate Store represents another server with its own cache.
    load_scheduler(&mut a).await;
    let mut other = connect(&Store::default());
    send(&mut other, &format!("SCRIPT EXISTS {SCHEDULER_SHA}")).await;
    expect(&mut other, "*1\r\n:0\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_pollers_race_without_consuming_future_jobs() {
    let store = Store::default();
    let mut producer = connect(&store);
    load_scheduler(&mut producer).await;
    load_script(&mut producer, LEGACY_SCRIPT, LEGACY_SHA).await;
    let mut a = connect(&store);
    let mut b = connect(&store);
    for _ in 0..20 {
        send(&mut producer, "ZADD schedule 10 due 11 future").await;
        expect(&mut producer, ":2\r\n").await;
        let command = format!("EVALSHA {SCHEDULER_SHA} 1 schedule 10");
        let poll = |mut c: DuplexStream, command: String| async move {
            send(&mut c, &command).await;
            c.shutdown().await.unwrap();
            let mut reply = String::new();
            timeout(Duration::from_secs(2), c.read_to_string(&mut reply))
                .await
                .unwrap()
                .unwrap();
            reply
        };
        let legacy = format!("EVALSHA {LEGACY_SHA} 1 schedule 10");
        let (x, y) = tokio::join!(poll(a, command), poll(b, legacy));
        let mut replies = [x, y];
        replies.sort();
        assert_eq!(replies, ["$-1\r\n", "$3\r\ndue\r\n"]);
        send(&mut producer, "ZRANGE schedule 0 -1\nDEL schedule").await;
        expect(&mut producer, "*1\r\n$6\r\nfuture\r\n:1\r\n").await;
        a = connect(&store);
        b = connect(&store);
    }
}

#[tokio::test]
async fn scheduler_errors_expiry_and_resp3_null() {
    let mut c = connect(&Store::default());
    send(&mut c, "SCRIPT LOAD return\nSCRIPT EXISTS\nEVALSHA\nEVALSHA unknown -1\nEVALSHA unknown 2 key\nEVALSHA unknown nope").await;
    expect(&mut c, "-ERR unsupported script: only Sidekiq LUA_ZPOPBYSCORE is supported\r\n-ERR unsupported SCRIPT subcommand or wrong number of arguments\r\n-ERR wrong number of arguments for 'evalsha' command\r\n-ERR Number of keys can't be negative\r\n-ERR Number of keys can't be greater than number of args\r\n-ERR value is not an integer or out of range\r\n").await;
    load_scheduler(&mut c).await;
    send(&mut c, &format!("EVALSHA {SCHEDULER_SHA} 0\nZADD schedule 1 due\nEVALSHA {SCHEDULER_SHA} 1 schedule nan\nZCARD schedule\nSET wrong x\nEVALSHA {SCHEDULER_SHA} 1 wrong 10\nPEXPIRE schedule 1")).await;
    expect(&mut c, "-ERR Sidekiq scheduler script requires one key and one score argument\r\n:1\r\n-ERR min or max is not a float\r\n:1\r\n+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n:1\r\n").await;
    sleep(Duration::from_millis(15)).await;
    send(
        &mut c,
        &format!("EVALSHA {SCHEDULER_SHA} 1 schedule 10\nEXISTS schedule\nHELLO 3\nPING"),
    )
    .await;
    expect(&mut c, "$-1\r\n:0\r\n").await;
    timeout(Duration::from_secs(2), async {
        let mut hello = Vec::new();
        while !hello.ends_with(b"+PONG\r\n") {
            hello.push(c.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    send(&mut c, &format!("EVALSHA {SCHEDULER_SHA} 1 schedule 10\nZADD schedule 1 due\nEVALSHA {} 1 schedule 1\nEVALSHA {SCHEDULER_SHA} 1 schedule 10", SCHEDULER_SHA.to_ascii_uppercase())).await;
    expect(&mut c, "_\r\n:1\r\n$3\r\ndue\r\n_\r\n").await;
}

#[tokio::test]
async fn scheduler_versions_have_independent_shared_cache_entries() {
    for ((first, first_sha), (second, second_sha)) in [
        (
            (SCHEDULER_SCRIPT, SCHEDULER_SHA),
            (LEGACY_SCRIPT, LEGACY_SHA),
        ),
        (
            (LEGACY_SCRIPT, LEGACY_SHA),
            (SCHEDULER_SCRIPT, SCHEDULER_SHA),
        ),
    ] {
        let store = Store::default();
        let mut loader = connect(&store);
        let mut evaluator = connect(&store);
        send(&mut evaluator, "SELECT 5").await;
        expect(&mut evaluator, "+OK\r\n").await;
        load_script(&mut loader, first, first_sha).await;
        send(
            &mut evaluator,
            &format!(
                "SCRIPT EXISTS {first_sha} {second_sha} unknown\nEVALSHA {second_sha} 1 schedule 10"
            ),
        )
        .await;
        expect(
            &mut evaluator,
            &format!("*3\r\n:1\r\n:0\r\n:0\r\n{NOSCRIPT}"),
        )
        .await;
        load_script(&mut loader, second, second_sha).await;
        send(
            &mut evaluator,
            &format!(
                "FLUSHDB\nSCRIPT EXISTS {} {}",
                first_sha.to_ascii_uppercase(),
                second_sha.to_ascii_uppercase()
            ),
        )
        .await;
        expect(&mut evaluator, "+OK\r\n*2\r\n:1\r\n:1\r\n").await;
        for flush in ["SCRIPT FLUSH", "SCRIPT FLUSH SYNC", "SCRIPT FLUSH ASYNC"] {
            send(&mut evaluator, flush).await;
            expect(&mut evaluator, "+OK\r\n").await;
            send(&mut loader,&format!("SCRIPT EXISTS {first_sha} {second_sha}\nEVALSHA {first_sha} 1 schedule 10\nEVALSHA {second_sha} 1 schedule 10")).await;
            expect(
                &mut loader,
                &format!("*2\r\n:0\r\n:0\r\n{NOSCRIPT}{NOSCRIPT}"),
            )
            .await;
            load_script(&mut loader, second, second_sha).await;
            send(
                &mut evaluator,
                &format!("SCRIPT EXISTS {first_sha} {second_sha}"),
            )
            .await;
            expect(&mut evaluator, "*2\r\n:0\r\n:1\r\n").await;
            load_script(&mut loader, first, first_sha).await;
        }
    }
}

#[tokio::test]
async fn both_scheduler_versions_pop_due_members_in_resp2_and_resp3() {
    for (source, sha) in [
        (SCHEDULER_SCRIPT, SCHEDULER_SHA),
        (LEGACY_SCRIPT, LEGACY_SHA),
    ] {
        for resp3 in [false, true] {
            let mut c = connect(&Store::default());
            load_script(&mut c, source, sha).await;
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
            send(&mut c,&format!("ZADD schedule 10 b 10 a 11 future\nEVALSHA {sha} 1 schedule 10\nEVALSHA {sha} 1 schedule 10\nEVALSHA {sha} 1 schedule 10\nZRANGE schedule 0 -1\nEVALSHA {sha} 1 schedule 11\nTYPE schedule")).await;
            expect(
                &mut c,
                &format!(
                    ":3\r\n$1\r\na\r\n$1\r\nb\r\n{}*1\r\n$6\r\nfuture\r\n$6\r\nfuture\r\n+none\r\n",
                    if resp3 { "_\r\n" } else { "$-1\r\n" }
                ),
            )
            .await;
            send(&mut c,&format!("ZADD schedule 1 due\nEVALSHA {sha} 1 schedule nan\nZCARD schedule\nSET wrong text\nEVALSHA {sha} 1 wrong 10")).await;
            expect(&mut c,":1\r\n-ERR min or max is not a float\r\n:1\r\n+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n").await;
        }
    }
}

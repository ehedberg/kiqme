use kiqme::{server::serve, store::Store};
use std::collections::BTreeSet;
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, DuplexStream},
    time::{Duration, sleep, timeout},
};
fn connect(store: &Store) -> DuplexStream {
    let (c, s) = io::duplex(4096);
    tokio::spawn(serve(s, Default::default(), 1, store.clone()));
    c
}
async fn send(c: &mut DuplexStream, a: &[&[u8]]) {
    let mut wire = format!("*{}\r\n", a.len()).into_bytes();
    for arg in a {
        wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        wire.extend_from_slice(arg);
        wire.extend_from_slice(b"\r\n");
    }
    c.write_all(&wire).await.unwrap();
}
async fn expect(c: &mut DuplexStream, wire: &[u8]) {
    let mut result = vec![0; wire.len()];
    timeout(Duration::from_secs(2), c.read_exact(&mut result))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, wire);
}
async fn line(c: &mut DuplexStream) -> Vec<u8> {
    let mut wire = vec![];
    while !wire.ends_with(b"\r\n") {
        wire.push(c.read_u8().await.unwrap());
    }
    wire.truncate(wire.len() - 2);
    wire
}
async fn bulk(c: &mut DuplexStream) -> Vec<u8> {
    let header = line(c).await;
    assert_eq!(header[0], b'$');
    let len = std::str::from_utf8(&header[1..])
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let mut value = vec![0; len + 2];
    c.read_exact(&mut value).await.unwrap();
    assert_eq!(&value[len..], b"\r\n");
    value.truncate(len);
    value
}
async fn page(c: &mut DuplexStream) -> (Vec<u8>, Vec<Vec<u8>>) {
    timeout(Duration::from_secs(2), async {
        assert_eq!(line(c).await, b"*2");
        let cursor = bulk(c).await;
        assert!(cursor.iter().all(u8::is_ascii_digit));
        let header = line(c).await;
        assert_eq!(header[0], b'*');
        let count = std::str::from_utf8(&header[1..])
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut values = vec![];
        for _ in 0..count {
            values.push(bulk(c).await);
        }
        (cursor, values)
    })
    .await
    .unwrap()
}

async fn command(c: &mut DuplexStream, a: &[&[u8]], reply: &[u8]) {
    send(c, a).await;
    expect(c, reply).await;
}
async fn full(c: &mut DuplexStream, cmd: &[u8], key: &[u8], opts: &[&[u8]]) -> Vec<Vec<u8>> {
    let mut cursor = b"0".to_vec();
    let mut values = vec![];
    for _ in 0..1000 {
        let mut a = vec![cmd];
        if cmd != b"SCAN" {
            a.push(key);
        }
        a.push(&cursor);
        a.extend_from_slice(opts);
        send(c, &a).await;
        let (next, rows) = page(c).await;
        values.extend(rows);
        cursor = next;
        if cursor == b"0" {
            return values;
        }
    }
    panic!("scan did not terminate");
}

#[tokio::test]
async fn key_scan_filters_types_patterns_expiry_and_selected_database() {
    let mut c = connect(&Store::default());
    for (a, r) in [
        (
            vec![b"SET".as_slice(), b"prefix:string", b"v"],
            b"+OK\r\n".as_slice(),
        ),
        (
            vec![b"HSET".as_slice(), b"prefix:hash", b"f", b"v"],
            b":1\r\n",
        ),
        (vec![b"SADD".as_slice(), b"prefix:set", b"m"], b":1\r\n"),
        (vec![b"RPUSH".as_slice(), b"prefix:list", b"v"], b":1\r\n"),
        (
            vec![b"ZADD".as_slice(), b"prefix:zset", b"1", b"m"],
            b":1\r\n",
        ),
        (
            vec![b"SET".as_slice(), b"expired", b"v", b"PX", b"1"],
            b"+OK\r\n",
        ),
    ] {
        command(&mut c, &a, r).await;
    }
    sleep(Duration::from_millis(10)).await;
    let keys: BTreeSet<_> = full(
        &mut c,
        b"SCAN",
        b"",
        &[b"MATCH", b"prefix:*", b"COUNT", b"1"],
    )
    .await
    .into_iter()
    .collect();
    assert_eq!(keys.len(), 5);
    for kind in [b"string".as_slice(), b"hash", b"list", b"set", b"zset"] {
        assert_eq!(
            full(&mut c, b"SCAN", b"", &[b"TYPE", kind, b"COUNT", b"1"]).await,
            vec![[b"prefix:".as_slice(), kind].concat()]
        );
    }
    assert!(
        full(&mut c, b"SCAN", b"", &[b"TYPE", b"unknown"])
            .await
            .is_empty()
    );
    assert!(
        !full(&mut c, b"SCAN", b"", &[])
            .await
            .contains(&b"expired".to_vec())
    );
    command(&mut c, &[b"SELECT", b"1"], b"+OK\r\n").await;
    assert!(full(&mut c, b"SCAN", b"", &[]).await.is_empty());
}

#[tokio::test]
async fn hash_and_zset_scan_pairs_are_flat_bulk_arrays_in_both_protocols() {
    for protocol in [b"2".as_slice(), b"3"] {
        let mut c = connect(&Store::default());
        send(&mut c, &[b"HELLO", protocol]).await;
        send(&mut c, &[b"PING"]).await;
        timeout(Duration::from_secs(2), async {
            let mut wire = vec![];
            while !wire.ends_with(b"+PONG\r\n") {
                wire.push(c.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        command(
            &mut c,
            &[b"HSET", b"h", b"\0\xff", b"\r\n", b"", b""],
            b":2\r\n",
        )
        .await;
        let mut pairs: Vec<_> = full(&mut c, b"HSCAN", b"h", &[b"COUNT", b"1"])
            .await
            .as_chunks::<2>()
            .0
            .iter()
            .map(|p| (p[0].clone(), p[1].clone()))
            .collect();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![(vec![], vec![]), (b"\0\xff".to_vec(), b"\r\n".to_vec())]
        );
        command(
            &mut c,
            &[
                b"ZADD", b"z", b"1e-8", b"small", b"+inf", b"inf", b"-0", b"zero",
            ],
            b":3\r\n",
        )
        .await;
        let mut pairs: Vec<_> = full(&mut c, b"ZSCAN", b"z", &[b"COUNT", b"1"])
            .await
            .as_chunks::<2>()
            .0
            .iter()
            .map(|p| (p[0].clone(), p[1].clone()))
            .collect();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![
                (b"inf".to_vec(), b"inf".to_vec()),
                (b"small".to_vec(), b"1e-8".to_vec()),
                (b"zero".to_vec(), b"0".to_vec())
            ]
        );
        assert_eq!(
            full(&mut c, b"HSCAN", b"h", &[b"MATCH", b"\0?"]).await,
            vec![b"\0\xff".to_vec(), b"\r\n".to_vec()]
        );
        assert_eq!(
            full(&mut c, b"ZSCAN", b"z", &[b"MATCH", b"sm*"]).await,
            vec![b"small".to_vec(), b"1e-8".to_vec()]
        );
    }
}

#[tokio::test]
async fn scans_survive_deletions_and_value_or_score_updates_between_pages() {
    for cmd in [b"SCAN".as_slice(), b"HSCAN", b"ZSCAN"] {
        let store = Store::default();
        let mut c = connect(&store);
        let mut other = connect(&store);
        for i in 0..40 {
            let key = format!("item:{i}");
            let a = match cmd {
                b"SCAN" => vec![b"SET".as_slice(), key.as_bytes(), b"v"],
                b"HSCAN" => vec![b"HSET".as_slice(), b"collection", key.as_bytes(), b"v"],
                _ => vec![b"ZADD".as_slice(), b"collection", b"1", key.as_bytes()],
            };
            command(
                &mut c,
                &a,
                if cmd == b"SCAN" {
                    b"+OK\r\n"
                } else {
                    b":1\r\n"
                },
            )
            .await;
        }
        let mut cursor = b"0".to_vec();
        let mut seen = BTreeSet::new();
        for _ in 0..100 {
            let mut a = vec![cmd];
            if cmd != b"SCAN" {
                a.push(b"collection");
            }
            a.extend([cursor.as_slice(), b"COUNT", b"1"]);
            send(&mut other, &a).await;
            let (next, rows) = page(&mut other).await;
            for key in rows.iter().step_by(if cmd == b"SCAN" { 1 } else { 2 }) {
                assert!(seen.insert(key.clone()));
                let a = match cmd {
                    b"SCAN" => vec![b"DEL".as_slice(), key],
                    b"HSCAN" => vec![b"HDEL".as_slice(), b"collection", key],
                    _ => vec![b"ZREM".as_slice(), b"collection", key],
                };
                command(&mut c, &a, b":1\r\n").await;
            }
            // Updates must not move unseen identities behind their scan cursor.
            if !seen.contains(b"item:39".as_slice()) {
                let a = match cmd {
                    b"SCAN" => vec![b"SET".as_slice(), b"item:39", b"updated"],
                    b"HSCAN" => vec![b"HSET".as_slice(), b"collection", b"item:39", b"updated"],
                    _ => vec![b"ZADD".as_slice(), b"collection", b"999", b"item:39"],
                };
                command(
                    &mut c,
                    &a,
                    if cmd == b"SCAN" {
                        b"+OK\r\n"
                    } else {
                        b":0\r\n"
                    },
                )
                .await;
            }
            cursor = next;
            if cursor == b"0" {
                break;
            }
        }
        assert_eq!(cursor, b"0");
        assert_eq!(seen.len(), 40);
    }
}

#[tokio::test]
async fn scan_errors_missing_keys_and_transaction_validation() {
    let mut c = connect(&Store::default());
    command(&mut c, &[b"SET", b"wrong", b"v"], b"+OK\r\n").await;
    for cmd in [b"HSCAN".as_slice(), b"ZSCAN"] {
        command(&mut c, &[cmd, b"wrong", b"bad"], b"-ERR invalid cursor\r\n").await;
        command(
            &mut c,
            &[cmd, b"missing", b"0", b"COUNT", b"bad"],
            b"*2\r\n$1\r\n0\r\n*0\r\n",
        )
        .await;
        command(
            &mut c,
            &[cmd, b"wrong", b"0", b"COUNT", b"bad"],
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        )
        .await;
    }
    command(
        &mut c,
        &[b"SCAN", b"0", b"COUNT", b"bad"],
        b"-ERR value is not an integer or out of range\r\n",
    )
    .await;
    command(&mut c, &[b"SCAN", b"0", b"TYPE"], b"-ERR syntax error\r\n").await;
    command(&mut c, &[b"MULTI"], b"+OK\r\n").await;
    for a in [
        vec![b"HSET".as_slice(), b"h", b"f", b"v"],
        vec![b"HSCAN".as_slice(), b"h", b"0"],
        vec![b"ZSCAN".as_slice(), b"wrong", b"0"],
        vec![b"SCAN".as_slice(), b"0", b"TYPE", b"hash"],
    ] {
        command(&mut c, &a, b"+QUEUED\r\n").await;
    }
    command(&mut c,&[b"EXEC"],b"*4\r\n:1\r\n*2\r\n$1\r\n0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n*2\r\n$1\r\n0\r\n*1\r\n$1\r\nh\r\n").await;
    for (cmd, key) in [
        (b"SCAN".as_slice(), None),
        (b"HSCAN".as_slice(), Some(b"h".as_slice())),
        (b"ZSCAN".as_slice(), Some(b"z".as_slice())),
    ] {
        command(&mut c, &[b"MULTI"], b"+OK\r\n").await;
        let mut a = vec![cmd];
        if let Some(key) = key {
            a.push(key);
        }
        send(&mut c, &a).await;
        expect(
            &mut c,
            format!(
                "-ERR wrong number of arguments for '{}' command\r\n",
                std::str::from_utf8(cmd).unwrap().to_ascii_lowercase()
            )
            .as_bytes(),
        )
        .await;
        command(
            &mut c,
            &[b"EXEC"],
            b"-EXECABORT Transaction discarded because of previous errors.\r\n",
        )
        .await;
    }
}

#[tokio::test]
async fn filtered_pages_continue_and_expired_collections_disappear() {
    let mut c = connect(&Store::default());
    command(&mut c, &[b"HSET", b"h", b"a", b"v", b"b", b"v"], b":2\r\n").await;
    command(&mut c, &[b"ZADD", b"z", b"1", b"a", b"2", b"b"], b":2\r\n").await;
    command(&mut c, &[b"SET", b"\0\xff", b"v"], b"+OK\r\n").await;
    assert_eq!(
        full(&mut c, b"SCAN", b"", &[b"MATCH", b"\0?"]).await,
        vec![b"\0\xff".to_vec()]
    );
    for (cmd, key) in [
        (b"SCAN".as_slice(), None),
        (b"HSCAN".as_slice(), Some(b"h".as_slice())),
        (b"ZSCAN".as_slice(), Some(b"z".as_slice())),
    ] {
        let mut args = vec![cmd];
        if let Some(key) = key {
            args.push(key);
        }
        args.extend([b"0".as_slice(), b"MATCH", b"no-match", b"COUNT", b"1"]);
        send(&mut c, &args).await;
        let (cursor, rows) = page(&mut c).await;
        assert_ne!(cursor, b"0");
        assert!(rows.is_empty());
        assert!(
            full(
                &mut c,
                cmd,
                key.unwrap_or(b""),
                &[b"MATCH", b"no-match", b"COUNT", b"1"]
            )
            .await
            .is_empty()
        );
    }
    for key in [b"h", b"z"] {
        command(&mut c, &[b"PEXPIRE", key, b"1"], b":1\r\n").await;
    }
    sleep(Duration::from_millis(10)).await;
    for (cmd, key) in [
        (b"HSCAN".as_slice(), b"h".as_slice()),
        (b"ZSCAN".as_slice(), b"z".as_slice()),
    ] {
        command(
            &mut c,
            &[cmd, key, b"0", b"COUNT", b"invalid"],
            b"*2\r\n$1\r\n0\r\n*0\r\n",
        )
        .await;
    }
}

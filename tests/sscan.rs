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
async fn add(c: &mut DuplexStream, values: &[Vec<u8>]) {
    let mut a = vec![&b"SADD"[..], b"s"];
    a.extend(values.iter().map(Vec::as_slice));
    send(c, &a).await;
    expect(c, format!(":{}\r\n", values.len()).as_bytes()).await;
}
async fn scan_all(c: &mut DuplexStream, pattern: &[u8], count: &[u8]) -> BTreeSet<Vec<u8>> {
    let mut cursor = b"0".to_vec();
    let mut seen = BTreeSet::new();
    for _ in 0..1000 {
        send(
            c,
            &[b"SSCAN", b"s", &cursor, b"MATCH", pattern, b"COUNT", count],
        )
        .await;
        let (next, values) = page(c).await;
        seen.extend(values);
        cursor = next;
        if cursor == b"0" {
            return seen;
        }
    }
    panic!("scan did not terminate");
}

#[tokio::test]
async fn cursors_cross_connections_and_survive_removing_earlier_members() {
    let store = Store::default();
    let mut a = connect(&store);
    let mut b = connect(&store);
    let values: Vec<_> = (0..80)
        .map(|n| format!("process:{n}").into_bytes())
        .collect();
    add(&mut a, &values).await;
    let mut cursor = b"0".to_vec();
    let mut seen = BTreeSet::new();
    for i in 0..100 {
        let c = if i % 2 == 0 { &mut a } else { &mut b };
        let count = if i % 3 == 0 { b"1" } else { b"3" };
        send(c, &[b"SSCAN", b"s", &cursor, b"COUNT", count]).await;
        let (next, members) = page(c).await;
        for member in members {
            assert!(seen.insert(member.clone()));
            send(c, &[b"SREM", b"s", &member]).await;
            expect(c, b":1\r\n").await;
        }
        send(c, &[b"SADD", b"s", b"temporary"]).await;
        expect(c, b":1\r\n").await;
        send(c, &[b"SREM", b"s", b"temporary"]).await;
        expect(c, b":1\r\n").await;
        cursor = next;
        if cursor == b"0" {
            break;
        }
    }
    assert_eq!(cursor, b"0");
    assert_eq!(seen, values.into_iter().collect());
    send(&mut a, &[b"TYPE", b"s"]).await;
    expect(&mut a, b"+none\r\n").await;
}

#[tokio::test]
async fn match_supports_binary_globs_ranges_escapes_and_empty_members() {
    let mut c = connect(&Store::default());
    let values = [
        b"".to_vec(),
        b"a".to_vec(),
        b"b".to_vec(),
        b"c".to_vec(),
        b"abc".to_vec(),
        b"a*c".to_vec(),
        b"a?c".to_vec(),
        b"a[c".to_vec(),
        b"\0\xff".to_vec(),
        vec![255],
    ];
    add(&mut c, &values).await;
    for (pattern, expected) in [
        (&b""[..], vec![&b""[..]]),
        (b"a?c", vec![&b"abc"[..], b"a*c", b"a?c", b"a[c"]),
        (b"[c-a]", vec![&b"a"[..], b"b", b"c"]),
        (b"[^ab]", vec![&b"c"[..], &[255]]),
        (b"a\\*c", vec![&b"a*c"[..]]),
        (b"a\\?c", vec![&b"a?c"[..]]),
        (b"a[[]c", vec![&b"a[c"[..]]),
        (b"[a", vec![&b"a"[..]]),
        (b"\0?", vec![&b"\0\xff"[..]]),
        (b"[\x80-\xff]", vec![&[255][..]]),
        (b"[\0-\xff]", vec![&[255][..]]),
    ] {
        assert_eq!(
            scan_all(&mut c, pattern, b"1").await,
            expected.into_iter().map(<[u8]>::to_vec).collect(),
            "{pattern:?}"
        );
    }
    assert_eq!(
        scan_all(&mut c, b"*", b"9223372036854775807").await,
        values.into_iter().collect()
    );
}

#[tokio::test]
async fn empty_filtered_pages_are_not_end_of_scan_and_resp3_members_are_arrays() {
    let mut c = connect(&Store::default());
    send(&mut c, &[b"HELLO", b"3"]).await;
    send(&mut c, &[b"PING"]).await;
    timeout(Duration::from_secs(2), async {
        let mut bytes = vec![];
        while !bytes.ends_with(b"+PONG\r\n") {
            bytes.push(c.read_u8().await.unwrap());
        }
    })
    .await
    .unwrap();
    add(
        &mut c,
        &[b"one".to_vec(), b"two".to_vec(), b"three".to_vec()],
    )
    .await;
    send(
        &mut c,
        &[
            b"SSCAN",
            b"s",
            b"0",
            b"MATCH",
            b"no-such-member",
            b"COUNT",
            b"1",
        ],
    )
    .await;
    let (cursor, members) = page(&mut c).await;
    assert_ne!(cursor, b"0");
    assert!(members.is_empty());
    assert!(scan_all(&mut c, b"no-such-member", b"1").await.is_empty());
    send(&mut c, &[b"SSCAN", b"absent", b"0"]).await;
    expect(&mut c, b"*2\r\n$1\r\n0\r\n*0\r\n").await;
}

#[tokio::test]
async fn cursor_errors_options_and_lookup_precedence_match_redis() {
    let mut c = connect(&Store::default());
    add(&mut c, &[b"member".to_vec()]).await;
    send(&mut c, &[b"SET", b"wrong", b"value"]).await;
    expect(&mut c, b"+OK\r\n").await;
    for cursor in [b"-1".as_slice(), b"1x", b"0 ", b"18446744073709551616", b""] {
        send(&mut c, &[b"SSCAN", b"wrong", cursor, b"COUNT", b"0"]).await;
        expect(&mut c, b"-ERR invalid cursor\r\n").await;
    }
    for cursor in [
        b"+0".as_slice(),
        b"-0",
        b" 0",
        b"00",
        b"18446744073709551615",
    ] {
        send(&mut c, &[b"SSCAN", b"missing", cursor, b"bad-option"]).await;
        expect(&mut c, b"*2\r\n$1\r\n0\r\n*0\r\n").await;
    }
    for (options, error) in [
        (
            vec![b"COUNT".as_slice(), b"0"],
            b"-ERR syntax error\r\n".as_slice(),
        ),
        (
            vec![b"COUNT".as_slice(), b"-1"],
            b"-ERR syntax error\r\n".as_slice(),
        ),
        (
            vec![b"COUNT".as_slice(), b"01"],
            b"-ERR value is not an integer or out of range\r\n".as_slice(),
        ),
        (
            vec![b"MATCH".as_slice()],
            b"-ERR syntax error\r\n".as_slice(),
        ),
        (
            vec![b"BOGUS".as_slice(), b"1"],
            b"-ERR syntax error\r\n".as_slice(),
        ),
    ] {
        let mut args = vec![b"SSCAN".as_slice(), b"s", b"0"];
        args.extend(options.iter().copied());
        send(&mut c, &args).await;
        expect(&mut c, error).await;
        args[1] = b"wrong";
        send(&mut c, &args).await;
        expect(
            &mut c,
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        )
        .await;
    }
    send(
        &mut c,
        &[
            b"SSCAN", b"s", b"0", b"match", b"no", b"MATCH", b"*", b"COUNT", b"1",
        ],
    )
    .await;
    assert_eq!(
        page(&mut c).await,
        (b"0".to_vec(), vec![b"member".to_vec()])
    );
}

#[tokio::test]
async fn scan_observes_database_expiry_and_transaction_state() {
    let mut c = connect(&Store::default());
    add(&mut c, &[b"member".to_vec()]).await;
    send(&mut c, &[b"PEXPIRE", b"s", b"20"]).await;
    expect(&mut c, b":1\r\n").await;
    send(&mut c, &[b"SELECT", b"1"]).await;
    expect(&mut c, b"+OK\r\n").await;
    send(&mut c, &[b"SSCAN", b"s", b"0"]).await;
    expect(&mut c, b"*2\r\n$1\r\n0\r\n*0\r\n").await;
    send(&mut c, &[b"SELECT", b"0"]).await;
    expect(&mut c, b"+OK\r\n").await;
    sleep(Duration::from_millis(35)).await;
    send(&mut c, &[b"SSCAN", b"s", b"0"]).await;
    expect(&mut c, b"*2\r\n$1\r\n0\r\n*0\r\n").await;
    for args in [
        vec![b"MULTI".as_slice()],
        vec![b"SADD".as_slice(), b"s", b"member"],
        vec![b"SSCAN".as_slice(), b"s", b"0"],
        vec![b"SSCAN".as_slice(), b"s", b"0", b"COUNT", b"0"],
    ] {
        send(&mut c, &args).await;
    }
    expect(&mut c, b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n").await;
    send(&mut c, &[b"EXEC"]).await;
    expect(
        &mut c,
        b"*3\r\n:1\r\n*2\r\n$1\r\n0\r\n*1\r\n$6\r\nmember\r\n-ERR syntax error\r\n",
    )
    .await;
    send(&mut c, &[b"MULTI"]).await;
    send(&mut c, &[b"SSCAN", b"s"]).await;
    send(&mut c, &[b"EXEC"]).await;
    expect(&mut c,b"+OK\r\n-ERR wrong number of arguments for 'sscan' command\r\n-EXECABORT Transaction discarded because of previous errors.\r\n").await;
}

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
async fn bitfields_use_msb_order_cross_byte_boundaries_and_signed_values() {
    let mut c = connect(&Store::default());
    send(&mut c,"BITFIELD bits SET u4 0 10 SET u8 4 188 GET u12 0\nGET bits\nBITFIELD bits SET i8 #0 -1 GET u8 0 GET i8 0\nBITFIELD wide SET i64 0 -9223372036854775808 GET i64 0 INCRBY i64 0 -1").await;
    expect(&mut c,b"*3\r\n:0\r\n:0\r\n:2748\r\n$2\r\n\xab\xc0\r\n*3\r\n:-85\r\n:255\r\n:-1\r\n*3\r\n:0\r\n:-9223372036854775808\r\n:9223372036854775807\r\n").await;
}

#[tokio::test]
async fn overflow_modes_are_sticky_and_apply_to_set_and_increments() {
    let mut c = connect(&Store::default());
    send(&mut c,"BITFIELD bits SET u4 0 15 INCRBY u4 0 1 OVERFLOW SAT INCRBY u4 0 -1 INCRBY u4 0 99 OVERFLOW FAIL INCRBY u4 0 1 SET u4 0 16 GET u4 0\nBITFIELD fresh OVERFLOW FAIL INCRBY u1 16 2\nGET fresh\nBITFIELD bits OVERFLOW SAT SET u4 0 -1 GET u4 0\nBITFIELD signed OVERFLOW SAT SET i5 0 -9223372036854775808 GET i5 0").await;
    expect(&mut c,b"*7\r\n:0\r\n:0\r\n:0\r\n:15\r\n$-1\r\n$-1\r\n:15\r\n*1\r\n$-1\r\n$3\r\n\0\0\0\r\n*2\r\n:15\r\n:15\r\n*2\r\n:0\r\n:15\r\n").await;
}

#[tokio::test]
async fn invalid_operations_validate_before_writes_and_readonly_does_not_create_keys() {
    let mut c = connect(&Store::default());
    send(&mut c,"BITFIELD_RO absent GET u16 #25\nBITFIELD absent\nBITFIELD_RO absent OVERFLOW SAT\nEXISTS absent\nBITFIELD absent SET u8 0 1 GET u64 0\nEXISTS absent\nBITFIELD_RO absent SET u8 0 1\nBITFIELD absent GET u8 -1\nBITFIELD absent GET u8 #9223372036854775807\nBITFIELD absent GET u8 4294967296\nBITFIELD absent SET u8 0 bad\nBITFIELD absent OVERFLOW nope\nSET wrong text\nBITFIELD wrong GET u8 0\nBITFIELD wrong GET u64 0").await;
    expect(&mut c,b"*1\r\n:0\r\n*0\r\n*0\r\n:0\r\n-ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.\r\n:0\r\n-ERR BITFIELD_RO only supports the GET subcommand\r\n-ERR bit offset is not an integer or out of range\r\n-ERR bit offset is not an integer or out of range\r\n-ERR bit offset is not an integer or out of range\r\n-ERR value is not an integer or out of range\r\n-ERR Invalid OVERFLOW type specified\r\n+OK\r\n*1\r\n:116\r\n-ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.\r\n").await;
    send(&mut c, "SADD wrongtype x\nBITFIELD_RO wrongtype GET u16 0").await;
    expect(
        &mut c,
        b":1\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    )
    .await;
}

#[tokio::test]
async fn bitfields_preserve_expiry_and_selected_database() {
    let mut c = connect(&Store::default());
    send(&mut c,"BITFIELD h INCRBY u16 #1 2\nPEXPIRE h 20\nBITFIELD h INCRBY u16 #1 3\nSELECT 1\nBITFIELD_RO h GET u16 #1\nSELECT 0").await;
    expect(
        &mut c,
        b"*1\r\n:2\r\n:1\r\n*1\r\n:5\r\n+OK\r\n*1\r\n:0\r\n+OK\r\n",
    )
    .await;
    sleep(Duration::from_millis(35)).await;
    send(&mut c, "BITFIELD_RO h GET u16 #1\nEXISTS h").await;
    expect(&mut c, b"*1\r\n:0\r\n:0\r\n").await;
}

#[tokio::test]
async fn resp3_fail_nulls_and_transaction_error_timing() {
    let mut c = connect(&Store::default());
    resp3(&mut c).await;
    send(&mut c,"MULTI\nBITFIELD h OVERFLOW FAIL INCRBY u1 0 2\nBITFIELD_RO h GET u1 0\nBITFIELD h GET u64 0\nBITFIELD h INCRBY u1 0 1\nEXEC\nMULTI\nBITFIELD_RO\nEXEC").await;
    expect(&mut c,b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*4\r\n*1\r\n_\r\n*1\r\n:0\r\n-ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.\r\n*1\r\n:1\r\n+OK\r\n-ERR wrong number of arguments for 'bitfield_ro' command\r\n-EXECABORT Transaction discarded because of previous errors.\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_histogram_increments_are_atomic() {
    let store = Store::default();
    let update = |mut c: DuplexStream| async move {
        send(
            &mut c,
            &"BITFIELD h OVERFLOW SAT INCRBY u16 #0 1\n".repeat(50),
        )
        .await;
        c.shutdown().await.unwrap();
        let mut wire = String::new();
        timeout(Duration::from_secs(2), c.read_to_string(&mut wire))
            .await
            .unwrap()
            .unwrap();
        wire.lines()
            .filter_map(|s| s.strip_prefix(':'))
            .map(|s| s.parse::<i64>().unwrap())
            .collect::<Vec<_>>()
    };
    let (mut a, b) = tokio::join!(update(connect(&store)), update(connect(&store)));
    a.extend(b);
    a.sort_unstable();
    assert_eq!(a, (1..=100).collect::<Vec<_>>());
}

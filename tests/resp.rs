use kiqme::{
    resp::{Decoder, Limits, Protocol::*, Reply::*},
    server::serve,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[test]
fn fragmented_binary_and_pipeline() {
    let frame = b"*3\r\n$4\r\nECHO\r\n$0\r\n\r\n$4\r\n\x00\xff\r\n\r\n";
    let mut decoder = Decoder::default();
    let limits = Limits {
        frame_bytes: frame.len(),
        arguments: 3,
    };
    for i in 0..frame.len() {
        assert!(decoder.decode(&frame[..i], limits).unwrap().is_none());
    }
    let input = frame.repeat(2);
    let request = decoder.decode(&input, limits).unwrap().unwrap();
    assert_eq!(request.consumed, frame.len());
    assert_eq!(request.args, [&b"ECHO"[..], b"", b"\x00\xff\r\n"]);
    assert!(
        decoder
            .decode(&input[request.consumed..], limits)
            .unwrap()
            .is_some()
    );
}

#[test]
fn rejects_bad_frames_and_oversize_declarations() {
    for input in [
        "PING",
        "*0\r\n",
        "*3\r\n",
        "*1\r\n$-1\r\n",
        "*1\r\n$40\r\n",
        "*1\r\n$1\r\na!!",
        "*18446744073709551616\r\n",
        "*1\rX",
    ] {
        assert!(
            Decoder::default()
                .decode(
                    input.as_bytes(),
                    Limits {
                        frame_bytes: 40,
                        arguments: 2
                    }
                )
                .is_err(),
            "{input:?}"
        );
    }
}

#[test]
fn reply_versions() {
    let reply = Map(vec![(
        Bulk(b"k"),
        Set(vec![Boolean(true), Double(1.5), Null, NullArray]),
    )]);
    let mut buf = vec![];
    reply.encode(V2, &mut buf).unwrap();
    assert_eq!(
        buf,
        b"*2\r\n$1\r\nk\r\n*4\r\n:1\r\n$3\r\n1.5\r\n$-1\r\n*-1\r\n"
    );
    buf.clear();
    reply.encode(V3, &mut buf).unwrap();
    assert_eq!(buf, b"%1\r\n$1\r\nk\r\n~4\r\n#t\r\n,1.5\r\n_\r\n_\r\n");
    assert!(Simple("bad\r\n").encode(V3, &mut buf).is_err());
    for protocol in [V2, V3] {
        buf.clear();
        OwnedError("ERR Unsupported option INVALID".to_owned())
            .encode(protocol, &mut buf)
            .unwrap();
        assert_eq!(buf, b"-ERR Unsupported option INVALID\r\n");
        assert!(
            OwnedError("bad\r\n".to_owned())
                .encode(protocol, &mut buf)
                .is_err()
        );
    }
}

#[tokio::test]
async fn tcp_pipeline_switches_protocol_and_closes_on_malformed_input() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    exercise(client, listener.accept().await.unwrap().0).await;
}

const PIPELINE: &[u8] = b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n*2\r\n$5\r\nHELLO\r\n$1\r\n2\r\n*1\r\n$4\r\nping\r\n*2\r\n$4\r\nECHO\r\n$1\r\n\0\r\n!";

#[tokio::test]
async fn fragmented_pipeline_switches_protocol() {
    let (client, server) = tokio::io::duplex(7);
    exercise(client, server).await;
}

async fn exercise<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
    client: T,
    server: T,
) {
    let worker = tokio::spawn(serve(server, Limits::default(), 1, Default::default()));
    let (mut reader, mut writer) = tokio::io::split(client);
    let send = tokio::spawn(async move {
        writer.write_all(PIPELINE).await.unwrap();
        writer.shutdown().await.unwrap();
    });
    let mut result = String::new();
    reader.read_to_string(&mut result).await.unwrap();
    send.await.unwrap();
    worker.await.unwrap().unwrap();
    assert!(result.starts_with("%7\r\n"));
    assert!(result.contains("\r\n*14\r\n"));
    assert!(result.ends_with("+PONG\r\n$1\r\n\0\r\n-ERR Protocol error: unexpected type\r\n"));
}

#[test]
fn sorted_scores_preserve_binary_members_and_float_notation() {
    let reply = Scored(vec![(vec![0, 255], 1e-8), (b"large".to_vec(), 1e20)]);
    let mut buf = vec![];
    reply.encode(V2, &mut buf).unwrap();
    assert_eq!(
        buf,
        b"*4\r\n$2\r\n\0\xff\r\n$4\r\n1e-8\r\n$5\r\nlarge\r\n$5\r\n1e+20\r\n"
    );
    buf.clear();
    reply.encode(V3, &mut buf).unwrap();
    assert_eq!(
        buf,
        b"*2\r\n*2\r\n$2\r\n\0\xff\r\n,1e-8\r\n*2\r\n$5\r\nlarge\r\n,1e+20\r\n"
    );
}

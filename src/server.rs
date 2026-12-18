use crate::resp::{
    Decoder, Limits, Protocol,
    Reply::{self, *},
};
use crate::store::Store;
use bytes::{Buf, BufMut, BytesMut};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

fn dispatch<'a>(
    args: &[&'a [u8]],
    protocol: &mut Protocol,
    id: i64,
    store: &Store,
    db: &mut usize,
) -> Reply<'a> {
    match args[0].to_ascii_uppercase().as_slice() {
        b"HELLO" => {
            *protocol = match &args[1..] {
                [] => *protocol,
                [b"2"] => Protocol::V2,
                [b"3"] => Protocol::V3,
                [_] => return Error("NOPROTO unsupported protocol version"),
                _ => return Error("ERR unsupported HELLO options"),
            };
            Map(vec![
                (Bulk(b"server"), Bulk(b"kiqme")),
                (Bulk(b"version"), Bulk(env!("CARGO_PKG_VERSION").as_bytes())),
                (
                    Bulk(b"proto"),
                    Integer(if *protocol == Protocol::V3 { 3 } else { 2 }),
                ),
                (Bulk(b"id"), Integer(id)),
                (Bulk(b"mode"), Bulk(b"standalone")),
                (Bulk(b"role"), Bulk(b"master")),
                (Bulk(b"modules"), Array(vec![])),
            ])
        }
        b"PING" if args.len() == 1 => Simple("PONG"),
        b"PING" | b"ECHO" if args.len() == 2 => Bulk(args[1]),
        b"PING" | b"ECHO" => Error("ERR wrong number of arguments"),
        b"CLIENT" if args.len() == 4 && args[1].eq_ignore_ascii_case(b"SETINFO") => Simple("OK"),
        b"SELECT" if args.len() == 2 => match std::str::from_utf8(args[1])
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
        {
            Some(i) if i < 16 => {
                *db = i;
                Simple("OK")
            }
            _ => Error("ERR DB index is out of range"),
        },
        cmd => store.execute(*db, cmd, &args[1..]),
    }
}

pub async fn serve(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    limits: Limits,
    id: i64,
    store: Store,
) -> io::Result<()> {
    let mut db = 0;
    let mut protocol = Protocol::default();
    let mut decoder = Decoder::default();
    let mut input = BytesMut::with_capacity(8192);
    let mut output = Vec::new();
    loop {
        let n = stream.read_buf(&mut (&mut input).limit(8192)).await?;
        if n == 0 {
            return Ok(());
        }
        loop {
            match decoder.decode(&input, limits) {
                Ok(Some(req)) => {
                    if req.args[0].eq_ignore_ascii_case(b"BRPOP") {
                        stream.write_all(&output).await?;
                        output.clear();
                        let mut pending = BytesMut::new();
                        {
                            let wait = store.brpop(db, &req.args[1..]);
                            tokio::pin!(wait);
                            // Read ahead while blocked to detect disconnected consumers.
                            let reply = loop {
                                let mut chunk = (&mut pending).limit(8192);
                                tokio::select! {
                                    biased;
                                    n=stream.read_buf(&mut chunk)=>{
                                        if n?==0 || pending.len()>limits.frame_bytes {return Ok(());}
                                    }
                                    reply=&mut wait=>break reply,
                                }
                            };
                            reply.encode(protocol, &mut output)?;
                        }
                        input.advance(req.consumed);
                        input.extend_from_slice(&pending);
                        continue;
                    }
                    dispatch(&req.args, &mut protocol, id, &store, &mut db)
                        .encode(protocol, &mut output)?;
                    input.advance(req.consumed);
                }
                Ok(None) => break,
                Err(reason) => {
                    Error(&format!("ERR Protocol error: {reason}"))
                        .encode(protocol, &mut output)?;
                    return stream.write_all(&output).await;
                }
            }
        }
        stream.write_all(&output).await?;
        output.clear();
    }
}

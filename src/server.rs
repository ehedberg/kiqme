use crate::resp::{
    Decoder, Limits, Protocol,
    Reply::{self, *},
};
use crate::store::{Commands, Store};
use crate::transaction::{Transaction, valid_arity};
use bytes::{Buf, BufMut, BytesMut};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

fn dispatch<'a>(
    args: &[&'a [u8]],
    protocol: &mut Protocol,
    id: i64,
    store: &Commands<'_>,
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
    let _connection = store.connection();
    let mut db = 0;
    let mut protocol = Protocol::default();
    let mut transaction: Option<Transaction> = None;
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
                    let cmd = req.args[0].to_ascii_uppercase();
                    if matches!(cmd.as_slice(), b"MULTI" | b"EXEC" | b"DISCARD") {
                        let reply = if req.args.len() != 1 {
                            let name = String::from_utf8_lossy(&cmd).to_ascii_lowercase();
                            if cmd == b"EXEC" && transaction.take().is_some() {
                                Error(&format!("EXECABORT Transaction discarded because of: wrong number of arguments for '{name}' command")).encode(protocol, &mut output)?;
                            } else {
                                if let Some(tx) = transaction.as_mut() {
                                    tx.dirty = true;
                                }
                                Error(&format!(
                                    "ERR wrong number of arguments for '{name}' command"
                                ))
                                .encode(protocol, &mut output)?;
                            }
                            input.advance(req.consumed);
                            continue;
                        } else {
                            match cmd.as_slice() {
                                b"MULTI" if transaction.is_some() => {
                                    Error("ERR MULTI calls can not be nested")
                                }
                                b"MULTI" => {
                                    transaction = Some(Transaction::default());
                                    Simple("OK")
                                }
                                b"DISCARD" => {
                                    if transaction.take().is_some() {
                                        Simple("OK")
                                    } else {
                                        Error("ERR DISCARD without MULTI")
                                    }
                                }
                                b"EXEC" => match transaction.take() {
                                    None => Error("ERR EXEC without MULTI"),
                                    Some(tx) if tx.dirty => Error(
                                        "EXECABORT Transaction discarded because of previous errors.",
                                    ),
                                    Some(tx) => {
                                        // No socket I/O or async waits while the execution gate is held.
                                        // Encode each reply before dropping its owned queued arguments.
                                        store.with_commands(
                                            true,
                                            |commands| -> io::Result<()> {
                                                output.extend_from_slice(
                                                    format!("*{}\r\n", tx.commands.len())
                                                        .as_bytes(),
                                                );
                                                for args in &tx.commands {
                                                    let args: Vec<_> =
                                                        args.iter().map(Vec::as_slice).collect();
                                                    dispatch(
                                                        &args,
                                                        &mut protocol,
                                                        id,
                                                        commands,
                                                        &mut db,
                                                    )
                                                    .encode(protocol, &mut output)?;
                                                }
                                                Ok(())
                                            },
                                        )?;
                                        input.advance(req.consumed);
                                        continue;
                                    }
                                },
                                _ => unreachable!(),
                            }
                        };
                        reply.encode(protocol, &mut output)?;
                        input.advance(req.consumed);
                        continue;
                    }
                    if let Some(tx) = transaction.as_mut() {
                        match valid_arity(&cmd, &req.args) {
                            Some(true) => match tx.queue(&req.args, req.consumed, limits) {
                                Ok(()) => Simple("QUEUED").encode(protocol, &mut output)?,
                                Err(error) => Error(error).encode(protocol, &mut output)?,
                            },
                            invalid => {
                                tx.dirty = true;
                                if invalid.is_none() {
                                    if matches!(cmd.as_slice(), b"SCRIPT" | b"CLIENT")
                                        && req.args.len() >= 2
                                    {
                                        let subcommand = req.args[1].escape_ascii().to_string();
                                        let name = String::from_utf8_lossy(&cmd);
                                        Error(&format!("ERR unknown subcommand '{subcommand}'. Try {name} HELP.")).encode(protocol, &mut output)?;
                                    } else {
                                        Error("ERR unknown command")
                                            .encode(protocol, &mut output)?;
                                    }
                                } else {
                                    let name = String::from_utf8_lossy(&cmd).to_ascii_lowercase();
                                    Error(&format!(
                                        "ERR wrong number of arguments for '{name}' command"
                                    ))
                                    .encode(protocol, &mut output)?;
                                }
                            }
                        }
                        input.advance(req.consumed);
                        continue;
                    }
                    if cmd == b"BRPOP" {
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
                    store.with_commands(false, |commands| {
                        dispatch(&req.args, &mut protocol, id, commands, &mut db)
                            .encode(protocol, &mut output)
                    })?;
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

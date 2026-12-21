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

#[derive(Default)]
struct ConnectionState {
    db: usize,
    protocol: Protocol,
    transaction: Option<Transaction>,
}
impl ConnectionState {
    fn request(
        &mut self,
        args: &[&[u8]],
        consumed: usize,
        limits: Limits,
        id: i64,
        store: &Commands<'_>,
    ) -> io::Result<Vec<u8>> {
        let start = std::time::Instant::now();
        let result = self.request_inner(args, consumed, limits, id, store);
        store.metrics().request(
            crate::telemetry::command(args[0]),
            start.elapsed(),
            result
                .as_ref()
                .is_ok_and(|output| output.first() == Some(&b'-')),
        );
        result
    }

    fn request_inner(
        &mut self,
        args: &[&[u8]],
        consumed: usize,
        limits: Limits,
        id: i64,
        store: &Commands<'_>,
    ) -> io::Result<Vec<u8>> {
        store.begin_command();
        let Self {
            db,
            protocol,
            transaction,
        } = self;
        let mut output = Vec::new();
        let cmd = args[0].to_ascii_uppercase();
        if matches!(cmd.as_slice(), b"MULTI" | b"EXEC" | b"DISCARD") {
            let reply = if args.len() != 1 {
                let name = String::from_utf8_lossy(&cmd).to_ascii_lowercase();
                if cmd == b"EXEC" && transaction.take().is_some() {
                    Error(&format!("EXECABORT Transaction discarded because of: wrong number of arguments for '{name}' command")).encode(*protocol, &mut output)?;
                } else {
                    if let Some(tx) = transaction.as_mut() {
                        tx.dirty = true;
                    }
                    Error(&format!(
                        "ERR wrong number of arguments for '{name}' command"
                    ))
                    .encode(*protocol, &mut output)?;
                }
                return Ok(output);
            } else {
                match cmd.as_slice() {
                    b"MULTI" if transaction.is_some() => Error("ERR MULTI calls can not be nested"),
                    b"MULTI" => {
                        *transaction = Some(Transaction::default());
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
                        Some(tx) if tx.dirty => {
                            Error("EXECABORT Transaction discarded because of previous errors.")
                        }
                        Some(tx) => {
                            // No socket I/O or async waits while the execution gate is held.
                            // Encode each reply before dropping its owned queued arguments.
                            output.extend_from_slice(
                                format!("*{}\r\n", tx.commands.len()).as_bytes(),
                            );
                            for args in &tx.commands {
                                let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
                                let reply = dispatch(&args, protocol, id, store, db);
                                if reply.is_error() {
                                    store.metrics().error_replies.inc();
                                }
                                reply.encode(*protocol, &mut output)?;
                            }
                            return Ok(output);
                        }
                    },
                    _ => unreachable!(),
                }
            };
            reply.encode(*protocol, &mut output)?;
            return Ok(output);
        }
        if let Some(tx) = transaction.as_mut() {
            match valid_arity(&cmd, args) {
                Some(true) => match tx.queue(args, consumed, limits) {
                    Ok(()) => Simple("QUEUED").encode(*protocol, &mut output)?,
                    Err(error) => Error(error).encode(*protocol, &mut output)?,
                },
                invalid => {
                    tx.dirty = true;
                    if invalid.is_none() {
                        if matches!(cmd.as_slice(), b"SCRIPT" | b"CLIENT") && args.len() >= 2 {
                            let subcommand = args[1].escape_ascii().to_string();
                            let name = String::from_utf8_lossy(&cmd);
                            Error(&format!(
                                "ERR unknown subcommand '{subcommand}'. Try {name} HELP."
                            ))
                            .encode(*protocol, &mut output)?;
                        } else {
                            Error("ERR unknown command").encode(*protocol, &mut output)?;
                        }
                    } else {
                        let name = String::from_utf8_lossy(&cmd).to_ascii_lowercase();
                        Error(&format!(
                            "ERR wrong number of arguments for '{name}' command"
                        ))
                        .encode(*protocol, &mut output)?;
                    }
                }
            }
            return Ok(output);
        }

        dispatch(args, protocol, id, store, db).encode(*protocol, &mut output)?;
        Ok(output)
    }
}

pub async fn serve(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    limits: Limits,
    id: i64,
    store: Store,
) -> io::Result<()> {
    let _connection = store.connection();
    let mut stream = crate::telemetry::Metered {
        inner: stream,
        metrics: store.metrics(),
    };
    let mut state = ConnectionState::default();
    let mut decoder = Decoder::default();
    let mut input = BytesMut::with_capacity(8192);
    let mut output = Vec::new();
    loop {
        let n = stream
            .read_buf(&mut (&mut input).limit(if store.is_persistent() { 65536 } else { 8192 }))
            .await?;
        if n == 0 {
            return Ok(());
        }
        loop {
            match decoder.decode(&input, limits) {
                Ok(Some(req)) => {
                    if req.args[0].eq_ignore_ascii_case(b"BRPOP") && state.transaction.is_none() {
                        stream.write_all(&output).await?;
                        output.clear();
                        let mut pending = BytesMut::new();
                        {
                            let wait = store.brpop(state.db, &req.args[1..]);
                            tokio::pin!(wait);
                            let reply = loop {
                                let mut chunk = (&mut pending).limit(8192);
                                tokio::select! {
                                    biased;
                                    n=stream.read_buf(&mut chunk)=>{if n?==0 || pending.len()>limits.frame_bytes {return Ok(());}}
                                    reply=&mut wait=>break reply?,
                                }
                            };
                            reply.encode(state.protocol, &mut output)?;
                        }
                        input.advance(req.consumed);
                        input.extend_from_slice(&pending);
                        continue;
                    }
                    if store.is_persistent() {
                        let mut requests = Vec::new();
                        let mut size = 0;
                        // Only batch complete, already-buffered requests. BRPOP is a barrier.
                        while let Some(req) = decoder.decode(&input, limits).ok().flatten() {
                            if !requests.is_empty() && req.args[0].eq_ignore_ascii_case(b"BRPOP") {
                                break;
                            }
                            let consumed = req.consumed;
                            requests.push((
                                req.args.iter().map(|a| a.to_vec()).collect::<Vec<_>>(),
                                consumed,
                            ));
                            input.advance(consumed);
                            size += consumed;
                            if requests.len() >= 64 || size >= 256 * 1024 {
                                break;
                            }
                        }
                        let queued = state.transaction.as_ref().map_or(0, |tx| tx.bytes);
                        let (next, reply) = store
                            .submit(size.saturating_add(queued), move |commands| {
                                let mut output = Vec::new();
                                for (args, consumed) in requests {
                                    let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
                                    output.extend_from_slice(
                                        &state.request(&args, consumed, limits, id, commands)?,
                                    );
                                }
                                Ok((state, output))
                            })
                            .await?;
                        state = next;
                        output.extend_from_slice(&reply);
                    } else {
                        let consumed = req.consumed;
                        let transaction = req.args[0].eq_ignore_ascii_case(b"EXEC");
                        let reply = store.with_commands(transaction, |commands| {
                            state.request(&req.args, consumed, limits, id, commands)
                        })?;
                        output.extend_from_slice(&reply);
                        input.advance(consumed);
                    }
                }
                Ok(None) => break,
                Err(reason) => {
                    store.metrics().protocol_errors.inc();
                    store.metrics().error_replies.inc();
                    tracing::debug!(
                        event = "protocol_error",
                        connection_id = id,
                        "invalid or over-limit RESP frame"
                    );
                    Error(&format!("ERR Protocol error: {reason}"))
                        .encode(state.protocol, &mut output)?;
                    return stream.write_all(&output).await;
                }
            }
        }
        stream.write_all(&output).await?;
        output.clear();
    }
}

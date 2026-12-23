use crate::resp::{
    Decoder, Limits, Protocol,
    Reply::{self, *},
};
use crate::store::{Commands, RecoveryCoordinator, Store, journal_group};
use crate::transaction::{Transaction, valid_arity};
use bytes::{Buf, BufMut, BytesMut};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

fn dispatch<'a>(
    args: &[&'a [u8]],
    protocol: &mut Protocol,
    id: i64,
    store: Option<&Commands<'_>>,
    db: &mut usize,
    auth: &Authentication,
    authenticated: &mut bool,
) -> Reply<'a> {
    match args[0].to_ascii_uppercase().as_slice() {
        b"HELLO" => {
            let next = match args.get(1) {
                None => *protocol,
                Some(&b"2") => Protocol::V2,
                Some(&b"3") => Protocol::V3,
                _ => return Error("NOPROTO unsupported protocol version"),
            };
            let mut credentials = None;
            let mut i = 2;
            while i < args.len() {
                if args[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < args.len() {
                    credentials = Some((args[i + 1], args[i + 2]));
                    i += 3;
                } else if args[i].eq_ignore_ascii_case(b"SETNAME") && i + 1 < args.len() {
                    if args[i + 1].iter().any(|b| *b <= b' ' || *b >= 127) {
                        return Error(
                            "ERR Client names cannot contain spaces, newlines or special characters.",
                        );
                    }
                    i += 2;
                } else {
                    return Error("ERR syntax error in HELLO option");
                }
            }
            if let Some((user, password)) = credentials {
                if !auth.accepts(user, password) {
                    return Error(WRONGPASS);
                }
                *authenticated = true;
            }
            if !*authenticated {
                return Error(
                    "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time",
                );
            }
            *protocol = next;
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
        b"AUTH" => {
            let (user, password) = match &args[1..] {
                [password] => {
                    if auth.password.is_none() {
                        return Error(
                            "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
                        );
                    }
                    (&b"default"[..], *password)
                }
                [user, password] => (*user, *password),
                _ => return Error("ERR wrong number of arguments for 'auth' command"),
            };
            if auth.accepts(user, password) {
                *authenticated = true;
                Simple("OK")
            } else {
                Error(WRONGPASS)
            }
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
        cmd => match store {
            Some(store) => store.execute(*db, cmd, &args[1..]),
            None => Error(LOADING),
        },
    }
}

const LOADING: &str = "LOADING kiqme is recovering";
const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";

/// Immutable startup credentials. The configured user has access to all commands and keys.
/// Deliberately does not implement Debug to avoid exposing secrets in diagnostics.
#[derive(Clone)]
pub struct Authentication {
    username: Vec<u8>,
    password: Option<Vec<u8>>,
}
impl Default for Authentication {
    fn default() -> Self {
        Self {
            username: b"default".to_vec(),
            password: None,
        }
    }
}
impl Authentication {
    pub fn new(username: impl Into<Vec<u8>>, password: impl Into<Vec<u8>>) -> Self {
        Self {
            username: username.into(),
            password: Some(password.into()),
        }
    }
    fn accepts(&self, username: &[u8], password: &[u8]) -> bool {
        use subtle::ConstantTimeEq;
        username == self.username
            && self
                .password
                .as_ref()
                .is_none_or(|expected| bool::from(expected.as_slice().ct_eq(password)))
    }
}

#[derive(Default)]
struct ConnectionState {
    db: usize,
    auth: std::sync::Arc<Authentication>,
    authenticated: bool,
    protocol: Protocol,
    transaction: Option<Transaction>,
    rejected_multi: bool,
}
impl ConnectionState {
    // Setup never enters a store execution gate. Only eligible writes
    // reach the blocking journal writer, with their original wire bytes.
    async fn recovering(
        &mut self,
        route: &RecoveryCoordinator,
        req: &crate::resp::Request<'_>,
        input: &[u8],
        limits: Limits,
        id: i64,
        output: &mut Vec<u8>,
    ) -> io::Result<usize> {
        let cmd = req.args[0];
        let start = std::time::Instant::now();
        let reply = if !self.authenticated
            && !cmd.eq_ignore_ascii_case(b"HELLO")
            && !cmd.eq_ignore_ascii_case(b"AUTH")
        {
            Error("NOAUTH Authentication required.")
        } else if cmd.eq_ignore_ascii_case(b"MULTI") {
            self.rejected_multi = true;
            Error(LOADING)
        } else if let Some(n) = Store::enqueue_count(&req.args) {
            let mut commands = Vec::new();
            let mut records = Vec::new();
            let mut replies = Vec::new();
            let mut size = 0;
            let mut next = Some((n, req.consumed, cmd));
            let mut pipeline = Decoder::default();
            while let Some((count, consumed, name)) = next {
                let clock = std::time::Instant::now();
                let mut record = Vec::with_capacity(consumed + 1);
                record.push(self.db as u8);
                record.extend_from_slice(&input[size..size + consumed]);
                records.push(record);
                Integer(count).encode(self.protocol, &mut replies)?;
                commands.push((crate::telemetry::command(name), clock.elapsed()));
                size += consumed;
                if records.len() >= 64 || size >= 256 * 1024 {
                    break;
                }
                next = pipeline
                    .decode(&input[size..], limits)
                    .ok()
                    .flatten()
                    .and_then(|r| {
                        Store::enqueue_count(&r.args).map(|n| (n, r.consumed, r.args[0]))
                    });
            }
            if !route.append(size, records).await? {
                // Publication won. Decode the same bytes on the primary.
                return Ok(0);
            }
            for (name, elapsed) in commands {
                route.metrics().request(name, elapsed, false);
            }
            output.extend_from_slice(&replies);
            return Ok(size);
        } else if cmd.eq_ignore_ascii_case(b"ECHO") {
            Error(LOADING)
        } else {
            dispatch(
                &req.args,
                &mut self.protocol,
                id,
                None,
                &mut self.db,
                &self.auth,
                &mut self.authenticated,
            )
        };
        route.metrics().request(
            crate::telemetry::command(cmd),
            start.elapsed(),
            reply.is_error(),
        );
        reply.encode(self.protocol, output)?;
        Ok(req.consumed)
    }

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
        let mut denied = Vec::new();
        if !self.authenticated
            && !args[0].eq_ignore_ascii_case(b"AUTH")
            && !args[0].eq_ignore_ascii_case(b"HELLO")
        {
            Error("NOAUTH Authentication required.").encode(self.protocol, &mut denied)?;
            return Ok(denied);
        }
        let Self {
            auth,
            authenticated,
            db,
            protocol,
            transaction,
            ..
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
                        *transaction = Some(Transaction {
                            during_replay: store.admitting(),
                            ..Default::default()
                        });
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
                            if store.admitting() || store.companion().is_some() {
                                let frames: Vec<Vec<&[u8]>> = tx
                                    .commands
                                    .iter()
                                    .map(|args| args.iter().map(Vec::as_slice).collect())
                                    .collect();
                                let any_worker = match store.worker_transaction(*db, &frames) {
                                    Ok(worker) => worker,
                                    Err(reply) => {
                                        reply.encode(*protocol, &mut output)?;
                                        return Ok(output);
                                    }
                                };
                                if tx.during_replay && !any_worker && !journal_group(&frames) {
                                    Error(LOADING).encode(*protocol, &mut output)?;
                                    return Ok(output);
                                }
                                if any_worker && let Some(worker) = store.companion() {
                                    *transaction = Some(tx);
                                    return worker.with_commands(true, |commands| {
                                        self.request_inner(args, consumed, limits, id, commands)
                                    });
                                }
                                if !any_worker && !frames.is_empty() && store.admitting() {
                                    store.admit(*db, &frames)?.encode(*protocol, &mut output)?;
                                    return Ok(output);
                                }
                            }
                            // No socket I/O or async waits while the execution gate is held.
                            // Encode each reply before dropping its owned queued arguments.
                            output.extend_from_slice(
                                format!("*{}\r\n", tx.commands.len()).as_bytes(),
                            );
                            for args in &tx.commands {
                                let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
                                let reply = dispatch(
                                    &args,
                                    protocol,
                                    id,
                                    Some(store),
                                    db,
                                    auth,
                                    authenticated,
                                );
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

        if (store.companion().is_some() || store.admitting()) && store.mixed_keys(*db, args) {
            Error("ERR Cannot mix worker and job keys").encode(*protocol, &mut output)?;
            return Ok(output);
        }
        if let Some(worker) = store.companion() {
            if store.worker_command(*db, args) {
                return worker.with_commands(true, |commands| {
                    self.request_inner(args, consumed, limits, id, commands)
                });
            }
            if cmd == b"FLUSHDB" && args.len() == 1 {
                worker.with_commands(true, |commands| Ok(commands.execute(*db, &cmd, &[])))?;
            }
        }
        if store.admitting()
            && let Some(reply) = store.during_replay(*db, args)?
        {
            reply.encode(*protocol, &mut output)?;
            return Ok(output);
        }
        dispatch(args, protocol, id, Some(store), db, auth, authenticated)
            .encode(*protocol, &mut output)?;
        Ok(output)
    }
}

pub async fn serve(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    limits: Limits,
    id: i64,
    store: Store,
) -> io::Result<()> {
    serve_with_auth(
        stream,
        limits,
        id,
        store,
        std::sync::Arc::new(Authentication::default()),
    )
    .await
}

pub async fn serve_with_auth(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    limits: Limits,
    id: i64,
    store: Store,
    auth: std::sync::Arc<Authentication>,
) -> io::Result<()> {
    serve_until_shutdown(
        stream,
        limits,
        id,
        store,
        auth,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
}

pub async fn serve_until_shutdown(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    limits: Limits,
    id: i64,
    route: impl Into<RecoveryCoordinator>,
    auth: std::sync::Arc<Authentication>,
    shutdown: tokio_util::sync::CancellationToken,
) -> io::Result<()> {
    let route = route.into();
    let _connection = route.info().connect();
    let mut stream = crate::telemetry::Metered {
        inner: stream,
        metrics: route.metrics(),
    };
    let mut state = ConnectionState {
        authenticated: auth.password.is_none(),
        auth,
        ..ConnectionState::default()
    };
    let mut decoder = Decoder::default();
    let mut input = BytesMut::with_capacity(8192);
    let mut output = Vec::new();
    loop {
        // Stop at read boundaries. Never cancel a submitted commit or its reply.
        let mut chunk = (&mut input).limit(if route.primary().is_some_and(Store::is_persistent) {
            65536
        } else {
            8192
        });
        let n = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Ok(()),
            read = stream.read_buf(&mut chunk) => read?,
        };
        if n == 0 {
            return Ok(());
        }
        loop {
            match decoder.decode(&input, limits) {
                Ok(Some(req)) => {
                    // Keep a rejected transaction inert through its terminator,
                    // even across fragmented reads, BRPOP barriers and cutover.
                    if state.rejected_multi {
                        if req.args.len() == 1
                            && (req.args[0].eq_ignore_ascii_case(b"EXEC")
                                || req.args[0].eq_ignore_ascii_case(b"DISCARD"))
                        {
                            state.rejected_multi = false;
                        }
                        route.metrics().request(
                            crate::telemetry::command(req.args[0]),
                            std::time::Duration::ZERO,
                            true,
                        );
                        Error(LOADING).encode(state.protocol, &mut output)?;
                        input.advance(req.consumed);
                        continue;
                    }
                    if req.args[0].eq_ignore_ascii_case(b"BRPOP")
                        && state.transaction.is_none()
                        && state.authenticated
                    {
                        stream.write_all(&output).await?;
                        output.clear();
                        let mut pending = BytesMut::new();
                        {
                            let wait = route.brpop(state.db, &req.args[1..], &shutdown);
                            tokio::pin!(wait);
                            let reply = loop {
                                let mut chunk = (&mut pending).limit(8192);
                                tokio::select! {
                                    biased;
                                    n = stream.read_buf(&mut chunk), if !shutdown.is_cancelled() => {
                                        if n? == 0 || pending.len() > limits.frame_bytes {
                                            return Ok(());
                                        }
                                    }
                                    reply = &mut wait => match reply? {
                                        Some(reply) => break reply,
                                        None => return Ok(()),
                                    },
                                }
                            };
                            reply.encode(state.protocol, &mut output)?;
                        }
                        input.advance(req.consumed);
                        // A completed pop preserves pipeline order even during drain.
                        // The outer read boundary prevents taking any more input.
                        input.extend_from_slice(&pending);
                        continue;
                    }
                    let staging = if route.primary().is_none() {
                        route.full_staging()
                    } else {
                        None
                    };
                    let recovering = staging.is_some();
                    let Some(store) = staging.as_ref().or_else(|| route.primary()) else {
                        let consumed = state
                            .recovering(&route, &req, &input, limits, id, &mut output)
                            .await?;
                        input.advance(consumed);
                        continue;
                    };
                    if store.is_persistent() {
                        let mut requests = Vec::new();
                        let mut size = 0;
                        // Only batch complete, already-buffered requests. BRPOP is a barrier.
                        while let Some(req) = decoder.decode(&input[size..], limits).ok().flatten()
                        {
                            if !requests.is_empty() && req.args[0].eq_ignore_ascii_case(b"BRPOP") {
                                break;
                            }
                            let consumed = req.consumed;
                            requests.push((
                                req.args.iter().map(|a| a.to_vec()).collect::<Vec<_>>(),
                                consumed,
                            ));
                            size += consumed;
                            if requests.len() >= 64 || size >= 256 * 1024 {
                                break;
                            }
                        }
                        let queued = state.transaction.as_ref().map_or(0, |tx| tx.bytes);
                        let (next, reply) = store
                            .submit(size.saturating_add(queued), move |commands| {
                                // The publication gate can change hands while queued.
                                // Leave the entire batch untouched for primary dispatch.
                                if recovering && !commands.admitting() {
                                    return Ok((state, None));
                                }
                                let mut output = Vec::new();
                                for (args, consumed) in requests {
                                    let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
                                    output.extend_from_slice(
                                        &state.request(&args, consumed, limits, id, commands)?,
                                    );
                                }
                                Ok((state, Some(output)))
                            })
                            .await?;
                        state = next;
                        if let Some(reply) = reply {
                            input.advance(size);
                            output.extend_from_slice(&reply);
                        } else {
                            decoder = Decoder::default();
                        }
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
                    route.metrics().protocol_errors.inc();
                    route.metrics().error_replies.inc();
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

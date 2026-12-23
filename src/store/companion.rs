//! Worker data has one owner across startup and publication. In particular,
//! heartbeat RPOP must return a real signal once, never replay a destructive read.
use super::routing::worker_key;
use super::*;
use crate::resp::{Limits, Protocol};

pub(super) fn full_count(args: &[&[u8]]) -> Option<i64> {
    if let Some(n) = ingress::count(args) {
        return Some(n);
    }
    match args {
        [cmd, key, values @ ..]
            if cmd.eq_ignore_ascii_case(b"RPUSH")
                && key.starts_with(b"queue:")
                && !worker_key(key)
                && !values.is_empty() =>
        {
            Some(values.len() as i64)
        }
        [cmd, b"retry", score, _]
            if cmd.eq_ignore_ascii_case(b"ZADD")
                && crate::sorted_set::score(score).is_some_and(f64::is_finite) =>
        {
            Some(1)
        }
        _ => None,
    }
}

fn dead_transaction(frames: &[Vec<&[u8]>]) -> bool {
    let [add, trim, limit] = frames else {
        return false;
    };
    let [zadd, b"dead", time, _] = add.as_slice() else {
        return false;
    };
    let [by_score, b"dead", b"-inf", cutoff] = trim.as_slice() else {
        return false;
    };
    let [by_rank, b"dead", b"0", last] = limit.as_slice() else {
        return false;
    };
    zadd.eq_ignore_ascii_case(b"ZADD")
        && by_score.eq_ignore_ascii_case(b"ZREMRANGEBYSCORE")
        && by_rank.eq_ignore_ascii_case(b"ZREMRANGEBYRANK")
        && crate::sorted_set::score(time).is_some_and(f64::is_finite)
        && crate::sorted_set::score(cutoff).is_some_and(f64::is_finite)
        && number(last).is_some()
}

pub(crate) fn journal_group(frames: &[Vec<&[u8]>]) -> bool {
    dead_transaction(frames) || frames.iter().all(|a| full_count(a).is_some())
}

impl Commands<'_> {
    pub(crate) fn companion(&self) -> Option<&Store> {
        self.store.0.companion.get()
    }
    pub(crate) fn admitting(&self) -> bool {
        self.store.0.full && self.store.0.ingress.as_ref().is_some_and(|i| i.active())
    }
    pub(crate) fn admit(&self, db: usize, frames: &[Vec<&[u8]>]) -> io::Result<Reply<'static>> {
        let dead = dead_transaction(frames);
        if !dead && !frames.iter().all(|f| full_count(f).is_some()) {
            return Ok(Error("LOADING kiqme is recovering"));
        }
        let mut bytes = vec![db as u8];
        let mut replies = Vec::new();
        for (i, args) in frames.iter().enumerate() {
            Array(args.iter().map(|v| Bulk(v)).collect()).encode(Protocol::V2, &mut bytes)?;
            replies.push(Integer(if dead {
                i64::from(i == 0)
            } else {
                full_count(args).unwrap()
            }));
        }
        if !self.append(&[bytes])? {
            return Err(io::Error::other("journal detached during admission"));
        }
        Ok(Array(replies))
    }

    pub(crate) fn during_replay(
        &self,
        db: usize,
        args: &[&[u8]],
    ) -> io::Result<Option<Reply<'static>>> {
        let cmd = args[0].to_ascii_uppercase();
        if matches!(
            cmd.as_slice(),
            b"AUTH" | b"HELLO" | b"SELECT" | b"PING" | b"CLIENT" | b"INFO" | b"SCRIPT"
        ) {
            return Ok(None);
        }
        if let Some(n) = full_count(args) {
            self.admit(db, &[args.to_vec()])?;
            return Ok(Some(Integer(n)));
        }
        let summary = &self.store.0.saved[db];
        Ok(Some(match (cmd.as_slice(), &args[1..]) {
            (b"EVALSHA", [_, b"1", b"schedule" | b"retry", _]) => {
                if !self.store.0.scripts.contains(args[1]) {
                    crate::scripts::NOSCRIPT
                } else if crate::sorted_set::score(args[4]).is_none() {
                    Error("ERR min or max is not a float")
                } else {
                    Null
                }
            }
            (b"LINDEX", [b"queue:default", b"-1"]) => Null,
            (b"SSCAN", [b"queues", ..]) => summary.scan(&args[1..]),
            (b"LLEN", [key]) if key.starts_with(b"queue:") => summary.count(key),
            (b"ZCARD", [key @ (b"dead" | b"schedule" | b"retry")]) => summary.count(key),
            _ => Error("LOADING kiqme is recovering"),
        }))
    }
}
pub(super) fn replay_record(c: &Commands<'_>, record: &[u8]) -> io::Result<()> {
    let invalid = || io::Error::other("invalid ingress record");
    let (&db, mut bytes) = record.split_first().ok_or_else(invalid)?;
    if db >= 16 || bytes.is_empty() {
        return Err(invalid());
    }
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let req = crate::resp::Decoder::default()
            .decode(
                bytes,
                Limits {
                    frame_bytes: bytes.len(),
                    arguments: bytes.len(),
                },
            )
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        frames.push(req.args);
        bytes = &bytes[req.consumed..];
    }
    if !journal_group(&frames) {
        return Err(invalid());
    }
    for args in frames {
        c.begin_command();
        if !matches!(
            c.execute(db.into(), &args[0].to_ascii_uppercase(), &args[1..]),
            Integer(_)
        ) {
            return Err(io::Error::other(
                "ingress replay failed; check Sidekiq key types",
            ));
        }
    }
    Ok(())
}

// The Busy page sums individual queue lengths. Mirror just the registry and
// cardinalities, never queued payloads. A saved summary may lag a primary commit.
pub(super) fn summary_key(key: &[u8]) -> bool {
    matches!(key, b"queues" | b"schedule" | b"retry" | b"dead")
        || (key.starts_with(b"queue:") && !worker_key(key))
}

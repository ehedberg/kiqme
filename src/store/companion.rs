//! Worker data has one owner across startup and publication. In particular,
//! heartbeat RPOP must return a real signal once, never replay a destructive read.
use super::*;
use crate::resp::{Limits, Protocol};
use std::collections::HashSet;

fn worker_key(key: &[u8]) -> bool {
    if matches!(key, b"processes" | b"process_cleanup" | b"dear-leader")
        || [b"stat:".as_slice(), b"h|", b"j|", b"it-"]
            .iter()
            .any(|prefix| key.starts_with(prefix))
    {
        return true;
    }
    // Sidekiq::Component#identity = hostname:pid:SecureRandom.hex(6).
    if key.ends_with(b":work") || key.ends_with(b"-signals") {
        return true;
    }
    let mut parts = key.rsplitn(3, |b| *b == b':');
    let (Some(nonce), Some(pid), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    nonce.len() == 12
        && nonce.iter().all(u8::is_ascii_hexdigit)
        && !pid.is_empty()
        && pid.iter().all(u8::is_ascii_digit)
}

impl Commands<'_> {
    pub(crate) fn worker_command(&self, db: usize, args: &[&[u8]]) -> bool {
        let Some(&key) = args.get(1) else {
            return false;
        };
        if summary_key(key) {
            return false;
        }
        let cmd = args[0].to_ascii_uppercase();
        if matches!(
            cmd.as_slice(),
            b"AUTH"
                | b"HELLO"
                | b"CLIENT"
                | b"PING"
                | b"ECHO"
                | b"SELECT"
                | b"INFO"
                | b"SCRIPT"
                | b"EVALSHA"
                | b"SCAN"
        ) {
            return false;
        }
        if worker_key(key) {
            return true;
        }
        let owner = self.companion().unwrap_or(self.store);
        let keys = owner.0.databases[db].keys.lock().unwrap();
        let registered = match keys.get(b"processes".as_slice()).map(|e| &e.value) {
            Some(Value::Set(set)) => set.contains(key),
            _ => false,
        };
        registered || keys.contains_key(key)
    }

    // ProcessSet also accepts opaque identities. Include registrations and
    // lookups queued in this transaction without rescanning it for every key.
    pub(crate) fn worker_transaction(
        &self,
        db: usize,
        frames: &[Vec<&[u8]>],
    ) -> Result<bool, Reply<'static>> {
        let mut ids = HashSet::new();
        for args in frames {
            if let [op, b"processes", members @ ..] = args.as_slice()
                && (op.eq_ignore_ascii_case(b"SADD") || op.eq_ignore_ascii_case(b"SISMEMBER"))
            {
                ids.extend(members.iter().copied().filter(|key| !summary_key(key)));
            }
        }
        let mut owner = None;
        for args in frames {
            let registration = matches!(
                args[0].to_ascii_uppercase().as_slice(),
                b"HSET" | b"HMGET" | b"EXPIRE" | b"PEXPIRE"
            ) && args.get(1).is_some_and(|key| ids.contains(key));
            let worker = registration || self.worker_command(db, args);
            if self.mixed_keys(db, args)
                || args[0].eq_ignore_ascii_case(b"FLUSHDB")
                || owner.is_some_and(|previous| previous != worker)
            {
                return Err(Error("EXECABORT Cannot mix worker and job keys"));
            }
            owner = Some(worker);
        }
        Ok(owner.unwrap_or(false))
    }

    // An operation cannot atomically update both files. Never expose saved
    // summaries by accidentally routing a primary key to the companion.
    pub(crate) fn mixed_keys(&self, db: usize, args: &[&[u8]]) -> bool {
        if args.len() < 3 {
            return false;
        }
        let step = match args[0].to_ascii_uppercase().as_slice() {
            b"MSET" => 2,
            b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => 1,
            _ => return false,
        };
        let worker = self.worker_command(db, args);
        args[1..]
            .iter()
            .step_by(step)
            .skip(1)
            .any(|k| self.worker_command(db, &[args[0], k]) != worker)
    }
}

pub(super) fn full_count(args: &[&[u8]]) -> Option<i64> {
    if let Some(n) = ingress::count(args) {
        return Some(n);
    }
    match args {
        [cmd, key, values @ ..]
            if cmd.eq_ignore_ascii_case(b"RPUSH")
                && key.starts_with(b"queue:")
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
        if self.worker_command(db, args)
            || matches!(
                cmd.as_slice(),
                b"AUTH" | b"HELLO" | b"SELECT" | b"PING" | b"CLIENT" | b"INFO" | b"SCRIPT"
            )
        {
            return Ok(None);
        }
        if let Some(n) = full_count(args) {
            self.admit(db, &[args.to_vec()])?;
            return Ok(Some(Integer(n)));
        }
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
            (b"SSCAN", [b"queues", ..]) => self.execute(db, &cmd, &args[1..]),
            (b"LLEN", [key]) if key.starts_with(b"queue:") => self.saved_count(db, key),
            (b"ZCARD", [key @ (b"dead" | b"schedule" | b"retry")]) => self.saved_count(db, key),
            _ => Error("LOADING kiqme is recovering"),
        }))
    }
    fn saved_count(&self, db: usize, key: &[u8]) -> Reply<'static> {
        match self.execute(db, b"GET", &[key]) {
            Owned(value) => Integer(number(&value).unwrap_or_default()),
            Null => Integer(0),
            other => other,
        }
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
    matches!(key, b"queues" | b"schedule" | b"retry" | b"dead") || key.starts_with(b"queue:")
}
impl Store {
    pub(super) fn save_summary(
        &self,
        changed: Option<&BTreeMap<(usize, Data), BeforeImage>>,
    ) -> io::Result<()> {
        let Some(worker) = self.0.companion.get() else {
            return Ok(());
        };
        if worker.0.ingress.as_ref().unwrap().active() {
            return Ok(());
        }
        let mut keys = Vec::new();
        if let Some(changes) = changed {
            keys.extend(changes.keys().filter(|(_, k)| summary_key(k)).cloned());
        } else {
            for (db, database) in self.0.databases.iter().enumerate() {
                for source in [database, &worker.0.databases[db]] {
                    keys.extend(
                        source
                            .keys
                            .lock()
                            .unwrap()
                            .keys()
                            .filter(|k| summary_key(k))
                            .map(|k| (db, k.clone())),
                    );
                }
            }
        }
        if keys.is_empty() {
            return Ok(());
        }
        worker.with_commands(true, |c| {
            for (db, key) in keys {
                let value = self.0.databases[db]
                    .keys
                    .lock()
                    .unwrap()
                    .get(&key)
                    .and_then(|entry| match &entry.value {
                        Value::Set(set) if key == b"queues" => Some(Value::Set(set.clone())),
                        Value::DiskList(list) => {
                            Some(Value::String(list.len.to_string().into_bytes()))
                        }
                        Value::SortedSet(set) => {
                            Some(Value::String(set.entries().len().to_string().into_bytes()))
                        }
                        _ => None,
                    });
                let mut raw = worker.0.databases[db].keys.lock().unwrap();
                let mut map = Keyspace::new(&mut raw, c, db);
                if let Some(value) = value {
                    map.insert(key, Entry::new(value));
                } else {
                    map.remove(&key);
                }
            }
            Ok(())
        })
    }
}

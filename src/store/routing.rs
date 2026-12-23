//! Decide ownership once under the primary execution gate, before dispatch.
use super::*;
use std::collections::HashSet;
pub(super) fn worker_key(key: &[u8]) -> bool {
    if matches!(key, b"processes" | b"process_cleanup" | b"dear-leader")
        || [b"stat:".as_slice(), b"h|", b"j|", b"it-"]
            .iter()
            .any(|prefix| key.starts_with(prefix))
    {
        return true;
    }
    // Sidekiq::Component#identity = hostname:pid:SecureRandom.hex(6).
    let base = key
        .strip_suffix(b":work")
        .or_else(|| key.strip_suffix(b"-signals"));
    if base.is_some() && !key.starts_with(b"queue:") {
        return true;
    }
    let key = base.unwrap_or(key);
    let mut parts = key.rsplitn(3, |b| *b == b':');
    let (Some(nonce), Some(pid), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    nonce.len() == 12
        && nonce.iter().all(u8::is_ascii_hexdigit)
        && !pid.is_empty()
        && pid.iter().all(u8::is_ascii_digit)
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Target {
    Primary,
    Worker,
}

pub(crate) fn selected_db(value: &[u8]) -> Option<usize> {
    std::str::from_utf8(value)
        .ok()?
        .parse()
        .ok()
        .filter(|&i| i < 16)
}

// Command arguments are not necessarily keys. In particular a scheduler
// script supplies a digest and a key count before the sorted set.
fn keys<'a>(op: &[u8], args: &'a [&'a [u8]]) -> (&'a [&'a [u8]], usize) {
    match op {
        b"AUTH" | b"HELLO" | b"CLIENT" | b"PING" | b"ECHO" | b"SELECT" | b"INFO" | b"SCRIPT"
        | b"SCAN" => (&[], 1),
        b"EVALSHA" => (args.get(2..3).unwrap_or_default(), 1),
        b"MSET" => (args, 2),
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => (args, 1),
        b"BRPOP" => (&args[..args.len().saturating_sub(1)], 1),
        _ => (&args[..args.len().min(1)], 1),
    }
}

impl Commands<'_> {
    fn owns_worker_key(&self, db: usize, key: &[u8]) -> bool {
        if worker_key(key) {
            return true;
        }
        if companion::summary_key(key) {
            return false;
        }
        let owner = self.companion().unwrap_or(self.store);
        let keys = owner.0.databases[db].keys.lock().unwrap();
        keys.contains_key(key)
            || matches!(keys.get(b"processes".as_slice()).map(|e| &e.value),Some(Value::Set(set)) if set.contains(key))
    }

    fn primary_contains(&self, db: usize, key: &[u8]) -> bool {
        self.store.0.databases[db]
            .keys
            .lock()
            .unwrap()
            .contains_key(key)
    }

    // Registration can reserve an unused opaque identity. A ProcessSet[]
    // query may read a missing hash, but cannot authorize writes to it.
    pub(crate) fn plan<'a>(
        &self,
        mut db: usize,
        frames: &[impl AsRef<[&'a [u8]]>],
        transaction: bool,
    ) -> Result<Target, Reply<'static>> {
        if self.companion().is_none() && !self.admitting() {
            return Ok(Target::Primary);
        }
        let mixed = if transaction {
            Error("EXECABORT Cannot mix worker and job keys")
        } else {
            Error("ERR Cannot mix worker and job keys")
        };
        let mut registered = HashSet::new();
        let mut lookups = HashSet::new();
        let mut target = None;
        for frame in frames {
            let args = frame.as_ref();
            let op = args[0].to_ascii_uppercase();
            match (op.as_slice(), &args[1..]) {
                (b"FLUSHDB", _) if transaction => return Err(mixed),
                (b"SELECT", [value]) => db = selected_db(value).unwrap_or(db),
                (b"SADD", [b"processes", members @ ..]) => {
                    for &key in members {
                        if self.owns_worker_key(db, key) {
                            continue;
                        }
                        if self.admitting() && !self.store.0.empty_at_bootstrap {
                            return Err(Error("LOADING kiqme is recovering"));
                        }
                        if companion::summary_key(key) || self.primary_contains(db, key) {
                            return Err(mixed);
                        }
                        registered.insert((db, key));
                    }
                }
                (b"SISMEMBER", [b"processes", key]) => {
                    lookups.insert((db, *key));
                }
                _ => {}
            }
            let (keys, step) = keys(&op, &args[1..]);
            let mut owner = Target::Primary;
            for (i, &key) in keys.iter().step_by(step).enumerate() {
                let lookup = op == b"HMGET"
                    && lookups.contains(&(db, key))
                    && !companion::summary_key(key)
                    && (self.admitting() || !self.primary_contains(db, key));
                let worker =
                    self.owns_worker_key(db, key) || registered.contains(&(db, key)) || lookup;
                let next = if worker {
                    Target::Worker
                } else {
                    Target::Primary
                };
                if i > 0 && owner != next {
                    return Err(mixed);
                }
                owner = next;
            }
            if target.replace(owner).is_some_and(|old| old != owner) {
                return Err(mixed);
            }
        }
        Ok(target.unwrap_or(Target::Primary))
    }

    pub(crate) fn routed<T>(
        &self,
        target: Target,
        run: impl FnOnce(&Commands<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        if target == Target::Worker
            && let Some(worker) = self.companion()
        {
            return worker.with_commands(true, run);
        }
        run(self)
    }
}

use crate::resp::Limits;

#[derive(Default)]
pub(crate) struct Transaction {
    pub(crate) commands: Vec<Vec<Vec<u8>>>,
    pub(crate) dirty: bool,
    pub(crate) during_replay: bool,
    pub(crate) bytes: usize,
}
impl Transaction {
    pub(crate) fn queue(
        &mut self,
        args: &[&[u8]],
        bytes: usize,
        limits: Limits,
    ) -> Result<(), &'static str> {
        if self.dirty {
            return Ok(());
        }
        let size = self.bytes.checked_add(bytes);
        if size.is_none_or(|n| n > limits.frame_bytes) || self.commands.len() >= limits.arguments {
            self.dirty = true;
            self.commands.clear();
            return Err("OOM transaction exceeds configured limits");
        }
        self.bytes = size.unwrap();
        self.commands
            .push(args.iter().map(|arg| arg.to_vec()).collect());
        Ok(())
    }
}

// Redis checks command existence and arity while queuing, and checks values,
// types and options at execution. Keep this table aligned with command support.
pub(crate) fn valid_arity(cmd: &[u8], args: &[&[u8]]) -> Option<bool> {
    let n = args.len();
    if let Some(valid) = crate::hash::arity(cmd, n) {
        return Some(valid);
    }
    Some(match cmd {
        b"MULTI" | b"EXEC" | b"DISCARD" | b"FLUSHDB" => n == 1,
        b"HELLO" | b"INFO" => n >= 1,
        b"AUTH" => n == 2 || n == 3,
        b"PING" => n == 1 || n == 2,
        b"ECHO" | b"SELECT" | b"TYPE" | b"TTL" | b"PTTL" | b"PERSIST" | b"GET" | b"INCR"
        | b"SMEMBERS" | b"SCARD" | b"LLEN" | b"LPOP" | b"RPOP" | b"ZCARD" => n == 2,
        b"CLIENT" if n >= 2 => match args[1].to_ascii_uppercase().as_slice() {
            b"SETINFO" => n == 4,
            _ => return None,
        },
        b"SCRIPT" if n >= 2 => match args[1].to_ascii_uppercase().as_slice() {
            b"LOAD" => n == 3,
            b"EXISTS" => n >= 3,
            b"FLUSH" => n >= 2,
            _ => return None,
        },
        b"CLIENT" | b"SCRIPT" => false,
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => n >= 2,
        b"EXPIRE" | b"PEXPIRE" => n >= 3,
        b"SCAN" | b"BITFIELD" | b"BITFIELD_RO" => n >= 2,
        b"SET" | b"SSCAN" | b"HSCAN" | b"ZSCAN" => n >= 3,
        b"MSET" => n >= 3,
        b"INCRBY" | b"SISMEMBER" | b"LINDEX" => n == 3,
        b"SADD" | b"SREM" | b"LPUSH" | b"RPUSH" | b"ZREM" | b"BRPOP" | b"EVALSHA" => n >= 3,
        b"LRANGE" | b"LREM" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYSCORE" => n == 4,
        b"ZINCRBY" => n == 4,
        b"ZADD" | b"ZRANGE" => n >= 4,
        b"ZPOPMIN" => n == 2 || n == 3,
        _ => return None,
    })
}

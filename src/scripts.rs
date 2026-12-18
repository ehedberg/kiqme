use crate::resp::Reply::{self, *};
use std::sync::Mutex;

// Exact bytes of Sidekiq::Scheduled::Enq::LUA_ZPOPBYSCORE. The Ruby smoke
// test checks both the source and its SHA1 against the installed Sidekiq.
pub(crate) const SOURCE: &[u8] = include_bytes!("../scripts/sidekiq_zpopbyscore.lua");
pub(crate) const SHA: &[u8] = b"000a4c2f82df69db1780053377a2c9b0741570e0";
pub(crate) const NOSCRIPT: Reply = Error("NOSCRIPT No matching script. Please use EVAL.");

// Explicit source/SHA allowlist. Both variants use the same native atomic
// scheduler operation, but SCRIPT LOAD/EXISTS must track each SHA separately.
const SCRIPTS: [(&[u8], &[u8]); 2] = [
    (SOURCE, SHA),
    (
        include_bytes!("../scripts/sidekiq_zpopbyscore_legacy.lua"),
        b"f4a8a5467f9f4697a26fdfb839476b9ee52e897c",
    ),
];
fn script_index(sha: &[u8]) -> Option<usize> {
    SCRIPTS
        .iter()
        .position(|(_, digest)| sha.eq_ignore_ascii_case(digest))
}
#[derive(Default)]
pub(crate) struct ScriptCache(Mutex<[bool; SCRIPTS.len()]>);
impl ScriptCache {
    pub(crate) fn execute(&self, a: &[&[u8]]) -> Reply<'static> {
        let Some(subcommand) = a.first() else {
            return Error("ERR wrong number of arguments for 'script' command");
        };
        match subcommand.to_ascii_uppercase().as_slice() {
            b"LOAD" if a.len() == 2 => {
                let Some(index) = SCRIPTS.iter().position(|(source, _)| a[1] == *source) else {
                    return Error(
                        "ERR unsupported script: only Sidekiq LUA_ZPOPBYSCORE is supported",
                    );
                };
                self.0.lock().unwrap()[index] = true;
                Bulk(SCRIPTS[index].1)
            }
            b"EXISTS" if a.len() >= 2 => {
                let loaded = *self.0.lock().unwrap();
                Array(
                    a[1..]
                        .iter()
                        .map(|sha| {
                            Integer(i64::from(
                                script_index(sha).is_some_and(|index| loaded[index]),
                            ))
                        })
                        .collect(),
                )
            }
            b"FLUSH"
                if a.len() == 1
                    || (a.len() == 2
                        && (a[1].eq_ignore_ascii_case(b"SYNC")
                            || a[1].eq_ignore_ascii_case(b"ASYNC"))) =>
            {
                *self.0.lock().unwrap() = [false; SCRIPTS.len()];
                Simple("OK")
            }
            _ => Error("ERR unsupported SCRIPT subcommand or wrong number of arguments"),
        }
    }
    pub(crate) fn contains(&self, sha: &[u8]) -> bool {
        script_index(sha).is_some_and(|index| self.0.lock().unwrap()[index])
    }
}

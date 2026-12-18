use crate::resp::Reply;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

// This marker passes Sidekiq's minimum-version check; it is not a claim that
// kiqme implements all commands or behavior of that Redis release.
const COMPAT_VERSION: &str = "7.0.0";
pub(crate) struct Info {
    started: Instant,
    clients: AtomicUsize,
    connections: AtomicUsize,
    peak_payload: AtomicUsize,
}
impl Default for Info {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            clients: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            peak_payload: AtomicUsize::new(0),
        }
    }
}
pub(crate) struct Connection(Arc<Info>);
impl Drop for Connection {
    fn drop(&mut self) {
        self.0.clients.fetch_sub(1, Ordering::Relaxed);
    }
}
impl Info {
    pub(crate) fn connect(self: &Arc<Self>) -> Connection {
        self.clients.fetch_add(1, Ordering::Relaxed);
        self.connections.fetch_add(1, Ordering::Relaxed);
        Connection(self.clone())
    }
    pub(crate) fn reply(
        &self,
        sections: &[&[u8]],
        payload: usize,
        keyspace: &str,
        persistent: bool,
    ) -> Reply<'static> {
        let peak = self
            .peak_payload
            .fetch_max(payload, Ordering::Relaxed)
            .max(payload);
        let include = |name: &[u8]| {
            sections.is_empty()
                || sections.iter().any(|s| {
                    s.eq_ignore_ascii_case(name)
                        || s.eq_ignore_ascii_case(b"DEFAULT")
                        || s.eq_ignore_ascii_case(b"ALL")
                        || s.eq_ignore_ascii_case(b"EVERYTHING")
                })
        };
        let mut out = String::new();
        let mut section = |name: &str, content: String| {
            if include(name.as_bytes()) {
                if !out.is_empty() {
                    out.push_str("\r\n");
                }
                out.push_str(&format!("# {name}\r\n{content}"));
            }
        };
        let uptime = self.started.elapsed().as_secs();
        section(
            "Server",
            format!(
                "server_name:kiqme\r\nkiqme_version:{}\r\nredis_version:{COMPAT_VERSION}\r\nkiqme_redis_version_purpose:sidekiq_minimum_version_check\r\nredis_mode:standalone\r\nprocess_id:{}\r\nuptime_in_seconds:{uptime}\r\nuptime_in_days:{}\r\n",
                env!("CARGO_PKG_VERSION"),
                std::process::id(),
                uptime / 86400
            ),
        );
        section(
            "Clients",
            format!(
                "connected_clients:{}\r\n",
                self.clients.load(Ordering::Relaxed)
            ),
        );
        section(
            "Memory",
            format!(
                "used_memory:{payload}\r\nused_memory_human:{}\r\nused_memory_peak:{peak}\r\nused_memory_peak_human:{}\r\nkiqme_memory_measurement:logical_payload_bytes\r\nkiqme_memory_peak_sampling:info\r\nmaxmemory:0\r\nmaxmemory_policy:noeviction\r\n",
                human(payload),
                human(peak)
            ),
        );
        section(
            "Persistence",
            format!(
                "loading:0\r\naof_enabled:0\r\nkiqme_persistence_enabled:{}\r\nkiqme_storage_engine:{}\r\nkiqme_durability:{}\r\n",
                u8::from(persistent),
                if persistent { "redb" } else { "memory" },
                if persistent { "immediate" } else { "none" }
            ),
        );
        section(
            "Stats",
            format!(
                "total_connections_received:{}\r\n",
                self.connections.load(Ordering::Relaxed)
            ),
        );
        section(
            "Replication",
            "role:master\r\nconnected_slaves:0\r\n".into(),
        );
        section("Keyspace", keyspace.into());
        Reply::Owned(out.into_bytes())
    }
}
fn human(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{:.2}K", bytes as f64 / 1024.0)
    } else {
        format!("{:.2}M", bytes as f64 / (1024.0 * 1024.0))
    }
}

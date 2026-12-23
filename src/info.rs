use crate::resp::Reply;
use std::{sync::Arc, time::Instant};

// This marker passes Sidekiq's minimum-version check; it is not a claim that
// kiqme implements all commands or behavior of that Redis release.
const COMPAT_VERSION: &str = "7.0.0";
pub(crate) struct Info {
    started: Instant,
    pub(crate) metrics: crate::telemetry::Metrics,
}
impl Default for Info {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            metrics: Default::default(),
        }
    }
}
pub(crate) struct Connection(Arc<Info>);
impl Drop for Connection {
    fn drop(&mut self) {
        self.0.metrics.clients.dec();
    }
}
impl Info {
    pub(crate) fn connect(self: &Arc<Self>) -> Connection {
        self.metrics.clients.inc();
        self.metrics.connections.inc();
        Connection(self.clone())
    }
    pub(crate) fn reply(
        &self,
        sections: &[&[u8]],
        keyspace: &str,
        persistent: bool,
        loading: bool,
    ) -> Reply<'static> {
        let (payload, peak_payload) = self.metrics.dataset_memory();
        let include = |name: &[u8]| includes(sections, name);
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
                "connected_clients:{}\r\nblocked_clients:{}\r\n",
                self.metrics.clients.get(),
                self.metrics.blocked.get()
            ),
        );
        if include(b"Memory") {
            let memory = crate::memory::snapshot();
            let mut fields = format!(
                "used_memory:{}\r\nused_memory_human:{}\r\nused_memory_peak:{}\r\nused_memory_peak_human:{}\r\nallocator_allocated:{}\r\nmem_allocator:system\r\nkiqme_memory_measurement:{}\r\nkiqme_memory_peak_tracking:allocator_events\r\nkiqme_dataset_logical_bytes:{payload}\r\nkiqme_dataset_logical_peak_bytes:{peak_payload}\r\nmaxmemory:0\r\nmaxmemory_policy:noeviction\r\n",
                memory.allocated,
                human(memory.allocated),
                memory.peak,
                human(memory.peak),
                memory.allocated,
                crate::memory::MEASUREMENT
            );
            fields.push_str(&format!(
                "kiqme_rss_available:{}\r\n",
                u8::from(memory.resident.is_some())
            ));
            if let Some((rss, peak)) = memory.resident {
                fields.push_str(&format!("used_memory_rss:{rss}\r\nused_memory_rss_human:{}\r\nkiqme_used_memory_rss_peak:{peak}\r\nkiqme_used_memory_rss_peak_human:{}\r\nkiqme_rss_peak_tracking:os_high_water_mark\r\n", human(rss as usize), human(peak as usize)));
            }
            section("Memory", fields);
        }
        section(
            "Persistence",
            format!(
                "loading:{}\r\naof_enabled:0\r\nkiqme_persistence_enabled:{}\r\nkiqme_storage_engine:{}\r\nkiqme_durability:{}\r\nkiqme_commits:{}\r\nkiqme_storage_errors:{}\r\nkiqme_commit_seconds:{}\r\n",
                u8::from(loading),
                u8::from(persistent),
                if persistent { "redb" } else { "memory" },
                if persistent { "immediate" } else { "none" },
                self.metrics.commits.get(),
                self.metrics.storage_errors.get(),
                self.metrics
                    .phases
                    .with_label_values(&["commit"])
                    .get_sample_sum()
            ),
        );
        section(
            "Stats",
            format!(
                "total_connections_received:{}\r\ntotal_commands_processed:{}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\ntotal_error_replies:{}\r\nkiqme_protocol_errors:{}\r\nkiqme_slow_operations:{}\r\nkiqme_slow_logs_suppressed:{}\r\nkiqme_log_lines_dropped:{}\r\nkiqme_blocking_cancellations:{}\r\nkiqme_blocking_wait_seconds:{}\r\n",
                self.metrics.connections.get(),
                self.metrics.request_count(),
                self.metrics.input_bytes.get(),
                self.metrics.output_bytes.get(),
                self.metrics.error_replies.get(),
                self.metrics.protocol_errors.get(),
                self.metrics.slow.get(),
                self.metrics.slow_suppressed.get(),
                self.metrics.dropped_logs.get(),
                self.metrics.blocking_cancellations.get(),
                self.metrics.blocking.get_sample_sum()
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
    let mut value = bytes as f64;
    let mut unit = "B";
    for next in ["K", "M", "G", "T", "P"] {
        if value < 1024. {
            break;
        }
        value /= 1024.;
        unit = next;
    }
    if unit == "B" {
        format!("{bytes}B")
    } else {
        format!("{value:.2}{unit}")
    }
}

pub(crate) fn includes(sections: &[&[u8]], name: &[u8]) -> bool {
    sections.is_empty()
        || sections.iter().any(|s| {
            s.eq_ignore_ascii_case(name)
                || s.eq_ignore_ascii_case(b"DEFAULT")
                || s.eq_ignore_ascii_case(b"ALL")
                || s.eq_ignore_ascii_case(b"EVERYTHING")
        })
}

impl Info {
    pub(crate) fn prometheus(&self, persistent: bool, failed: bool) -> String {
        let mut out = prometheus::TextEncoder::new()
            .encode_to_string(&self.metrics.registry.gather())
            .expect("registered metrics encode");
        for (name, help, value) in [
            (
                "kiqme_uptime_seconds",
                "Seconds since store initialization.",
                self.started.elapsed().as_secs(),
            ),
            (
                "kiqme_persistence_enabled",
                "Whether redb persistence is enabled.",
                u64::from(persistent),
            ),
            (
                "kiqme_store_available",
                "Whether store operations can be served.",
                u64::from(!failed),
            ),
        ] {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"
            ));
        }
        let memory = crate::memory::snapshot();
        let (payload, peak_payload) = self.metrics.dataset_memory();
        for (name, help, value) in [
            (
                "kiqme_allocator_allocated_bytes",
                "Live process-wide Rust global allocator bytes (usable size on Linux/macOS; requested size elsewhere).",
                memory.allocated as u64,
            ),
            (
                "kiqme_allocator_allocated_peak_bytes",
                "Process-wide allocator high-water mark maintained on allocation events, independent of monitoring reads.",
                memory.peak as u64,
            ),
            (
                "kiqme_dataset_logical_bytes",
                "Stored logical dataset bytes, including disk lists and expired entries pending reclamation; excludes allocator overhead.",
                payload,
            ),
            (
                "kiqme_dataset_logical_peak_bytes",
                "Logical dataset high-water mark at command boundaries, including EXEC children and states later rolled back.",
                peak_payload,
            ),
        ] {
            gauge(&mut out, name, help, value);
        }
        out.push_str(&format!("# HELP kiqme_allocator_info Allocator measurement source.\n# TYPE kiqme_allocator_info gauge\nkiqme_allocator_info{{allocator=\"system\",measurement=\"{}\"}} 1\n", crate::memory::MEASUREMENT));
        gauge(
            &mut out,
            "kiqme_process_rss_available",
            "Whether OS resident memory and its high-water mark are available.",
            u64::from(memory.resident.is_some()),
        );
        if let Some((rss, peak)) = memory.resident {
            gauge(
                &mut out,
                "kiqme_process_resident_memory_bytes",
                "Current process RSS reported by the OS.",
                rss,
            );
            gauge(
                &mut out,
                "kiqme_process_resident_memory_peak_bytes",
                "Process RSS high-water mark maintained by the OS, independent of monitoring reads.",
                peak,
            );
        }
        out.push_str(&format!("# HELP kiqme_build_info Build version.\n# TYPE kiqme_build_info gauge\nkiqme_build_info{{version=\"{}\"}} 1\n", env!("CARGO_PKG_VERSION")));
        out
    }
}

fn gauge(out: &mut String, name: &str, help: &str, value: u64) {
    use std::fmt::Write;
    writeln!(
        out,
        "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
    )
    .unwrap();
}

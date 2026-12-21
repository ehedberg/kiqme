//! Shared measurements. Labels never contain client-provided arguments or keys.
use prometheus::{
    Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
};
use std::{
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) struct Metrics {
    pub registry: Registry,
    pub clients: IntGauge,
    pub connections: IntCounter,
    pub input_bytes: IntCounter,
    pub output_bytes: IntCounter,
    pub requests: IntCounterVec,
    pub total_requests: IntCounter,
    pub errors: IntCounter,
    pub error_replies: IntCounter,
    pub blocking_cancellations: IntCounter,
    pub protocol_errors: IntCounter,
    pub blocked: IntGauge,
    pub blocking: Histogram,
    pub execution: HistogramVec,
    pub phases: HistogramVec,
    pub storage_errors: IntCounter,
    pub commits: IntCounter,
    pub payload: AtomicU64,
    pub peak_payload: AtomicU64,
    pub sampled_at: IntGauge,
    pub keys: IntGauge,
    pub expires: IntGauge,
    pub dropped_logs: IntGauge,
    pub slow: IntCounter,
    pub slow_suppressed: IntCounter,
    slow_ms: AtomicU64,
    last_slow: Mutex<Option<Instant>>,
    sample_lock: Mutex<()>,
}
impl Default for Metrics {
    fn default() -> Self {
        let registry = Registry::new();
        macro_rules! register {
            ($metric:expr) => {{
                let metric = $metric.unwrap();
                registry.register(Box::new(metric.clone())).unwrap();
                metric
            }};
        }
        let counter = |name, help| register!(IntCounter::new(name, help));
        let gauge = |name, help| register!(IntGauge::new(name, help));
        let buckets = vec![0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1., 5.];
        Self {
            clients: gauge("kiqme_connected_clients", "Current RESP connections."),
            input_bytes: counter("kiqme_network_input_bytes_total", "RESP socket bytes received, including read-ahead and invalid requests."),
            output_bytes: counter("kiqme_network_output_bytes_total", "RESP socket bytes successfully written."),
            connections: counter("kiqme_connections_total", "Accepted RESP connections."),
            total_requests: counter("kiqme_commands_processed_total", "Completed decoded requests, including queueing and canceled BRPOP; excludes EXEC children."),
            requests: register!(IntCounterVec::new(Opts::new("kiqme_requests_total", "Decoded requests, including transaction queueing; EXEC children are not counted again."), &["command"])),
            error_replies: counter("kiqme_error_replies_total", "RESP errors, including EXEC children and protocol errors."),
            blocking_cancellations: counter("kiqme_blocking_cancellations_total", "BRPOP requests canceled before completion."),
            errors: counter("kiqme_request_errors_total", "Requests returning a top-level RESP error; excludes EXEC child errors."),
            protocol_errors: counter("kiqme_protocol_errors_total", "Malformed or over-limit RESP frames."),
            blocked: gauge("kiqme_blocked_clients", "BRPOP clients currently waiting for a producer."),
            blocking: register!(Histogram::with_opts(HistogramOpts::new("kiqme_blocking_wait_seconds", "Intentional BRPOP wait, including waits canceled by disconnect.").buckets(buckets.clone()))),
            execution: register!(HistogramVec::new(HistogramOpts::new("kiqme_request_execution_seconds", "Request execution and encoding; excludes execution gate, commit, socket I/O and intentional BRPOP wait. BRPOP sums completed queue checks.").buckets(buckets.clone()), &["command"])),
            phases: register!(HistogramVec::new(HistogramOpts::new("kiqme_operation_seconds", "Store phase duration; writer_queue includes admission and scheduling, gate excludes execution, commit measures durable redb finish.").buckets(buckets), &["phase"])),
            storage_errors: counter("kiqme_storage_errors_total", "Failed store commits; the store fails closed."),
            commits: counter("kiqme_commits_total", "Successful durable redb commits after startup."),
            payload: AtomicU64::new(0),
            peak_payload: AtomicU64::new(0),
            sampled_at: gauge("kiqme_keyspace_sample_timestamp_seconds", "Unix timestamp of last live keyspace count sample; zero means unavailable."),
            keys: gauge("kiqme_keys", "Live keys at the last dataset sample."),
            expires: gauge("kiqme_expiring_keys", "Live keys with expiry at the last dataset sample."),
            dropped_logs: gauge("kiqme_log_lines_dropped", "Cumulative lines dropped by the bounded nonblocking log writer; sampled by maintenance."),
            slow: counter("kiqme_slow_operations_total", "Operations exceeding the configured slow threshold."),
            slow_suppressed: counter("kiqme_slow_logs_suppressed_total", "Slow events omitted by the one-event-per-second log limit."),
            slow_ms: AtomicU64::new(100),
            last_slow: Mutex::new(None),
            sample_lock: Mutex::new(()),
            registry,
        }
    }
}
impl Metrics {
    pub fn request_count(&self) -> u64 {
        self.total_requests.get()
    }
    pub fn set_slow_ms(&self, ms: u64) {
        self.slow_ms.store(ms, Ordering::Relaxed);
    }
    pub fn dataset_memory(&self) -> (u64, u64) {
        let current = self.payload.load(Ordering::Relaxed);
        (
            current,
            self.peak_payload.load(Ordering::Relaxed).max(current),
        )
    }
    pub fn dataset_change(&self, before: u64, after: u64) {
        let current = if after >= before {
            let delta = after - before;
            self.payload.fetch_add(delta, Ordering::Relaxed) + delta
        } else {
            self.payload.fetch_sub(before - after, Ordering::Relaxed) - (before - after)
        };
        self.peak_payload.fetch_max(current, Ordering::Relaxed);
    }
    pub fn sample(&self, keys: usize, expires: usize) {
        let _sample = self.sample_lock.lock().unwrap();
        self.keys.set(keys.min(i64::MAX as usize) as i64);
        self.expires.set(expires.min(i64::MAX as usize) as i64);
        self.sampled_at.set(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64,
        );
    }
    pub fn request(&self, command: &'static str, elapsed: Duration, error: bool) {
        self.total_requests.inc();
        self.requests.with_label_values(&[command]).inc();
        if error {
            self.errors.inc();
            self.error_replies.inc();
        }
        self.execution
            .with_label_values(&[command])
            .observe(elapsed.as_secs_f64());
        self.slow_event("request", command, elapsed, error);
    }
    pub fn phase(&self, phase: &'static str, elapsed: Duration) {
        self.phase_result(phase, elapsed, false);
    }
    pub fn phase_result(&self, phase: &'static str, elapsed: Duration, error: bool) {
        self.phases
            .with_label_values(&[phase])
            .observe(elapsed.as_secs_f64());
        self.slow_event(phase, "none", elapsed, error);
    }
    fn slow_event(
        &self,
        phase: &'static str,
        command: &'static str,
        elapsed: Duration,
        error: bool,
    ) {
        let ms = self.slow_ms.load(Ordering::Relaxed);
        if ms == 0 || elapsed < Duration::from_millis(ms) {
            return;
        }
        self.slow.inc();
        let now = Instant::now();
        let mut last = self.last_slow.lock().unwrap();
        if last.is_some_and(|last| now.duration_since(last) < Duration::from_secs(1)) {
            self.slow_suppressed.inc();
            return;
        }
        *last = Some(now);
        drop(last);
        tracing::warn!(
            event = "slow_operation",
            phase,
            command,
            duration_ms = elapsed.as_secs_f64() * 1000.,
            error,
            "slow operation"
        );
    }
    pub fn blocked(&self) -> Blocking<'_> {
        self.blocked.inc();
        Blocking {
            metrics: self,
            start: Instant::now(),
        }
    }
}
pub(crate) struct Blocking<'a> {
    metrics: &'a Metrics,
    start: Instant,
}
impl Drop for Blocking<'_> {
    fn drop(&mut self) {
        self.metrics.blocked.dec();
        self.metrics
            .blocking
            .observe(self.start.elapsed().as_secs_f64());
    }
}
// Fixed vocabulary bounds both cardinality and log content, including unknown/binary commands.
pub(crate) fn command(raw: &[u8]) -> &'static str {
    const COMMANDS: &str = "AUTH HELLO CLIENT PING ECHO SELECT FLUSHDB INFO MULTI EXEC DISCARD TYPE EXISTS DEL UNLINK EXPIRE PEXPIRE TTL PTTL PERSIST SCAN SET GET MSET MGET INCR INCRBY BITFIELD BITFIELD_RO LPUSH RPUSH LPOP RPOP LLEN LINDEX LRANGE LREM BRPOP SADD SREM SCARD SISMEMBER SMEMBERS SSCAN HSET HMSET HSETNX HGET HMGET HGETALL HDEL HLEN HEXISTS HKEYS HVALS HINCRBY HSCAN ZADD ZINCRBY ZCARD ZREM ZPOPMIN ZRANGE ZREMRANGEBYRANK ZREMRANGEBYSCORE ZSCAN SCRIPT EVALSHA";
    COMMANDS
        .split_ascii_whitespace()
        .find(|name| raw.eq_ignore_ascii_case(name.as_bytes()))
        .unwrap_or("UNKNOWN")
}

// Counts a blocking request once, including cancellation, without charging the
// intentional producer wait to execution time or slow-operation diagnostics.
pub(crate) struct Brpop<'a> {
    metrics: &'a Metrics,
    pub elapsed: Duration,
    pub error: bool,
    pub completed: bool,
}
impl<'a> Brpop<'a> {
    pub fn new(metrics: &'a Metrics) -> Self {
        Self {
            metrics,
            elapsed: Duration::ZERO,
            error: false,
            completed: false,
        }
    }
}
impl Drop for Brpop<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.metrics.blocking_cancellations.inc();
        }
        self.metrics.request("BRPOP", self.elapsed, self.error);
    }
}

// Account actual I/O rather than encoded reply lengths: failed/partial writes
// and BRPOP read-ahead must not inflate or omit network counters.
pub(crate) struct Metered<'a, T> {
    pub inner: T,
    pub metrics: &'a Metrics,
}
impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Metered<'_, T> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let result = std::pin::Pin::new(&mut this.inner).poll_read(cx, buf);
        this.metrics
            .input_bytes
            .inc_by((buf.filled().len() - before) as u64);
        result
    }
}
impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Metered<'_, T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let result = std::pin::Pin::new(&mut this.inner).poll_write(cx, buf);
        if let std::task::Poll::Ready(Ok(n)) = &result {
            this.metrics.output_bytes.inc_by(*n as u64);
        }
        result
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{self, Write},
        sync::Arc,
    };
    #[derive(Clone)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn slow_events_are_structured_bounded_and_disableable() {
        let buffer = Buffer(Arc::default());
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        let metrics = Metrics::default();
        metrics.set_slow_ms(10);
        tracing::subscriber::with_default(subscriber, || {
            metrics.request(
                command(b"private\r\ncommand"),
                Duration::from_millis(20),
                true,
            );
            metrics.phase("commit", Duration::from_millis(30));
            metrics.set_slow_ms(0);
            metrics.phase("gate", Duration::from_secs(10));
        });
        assert_eq!(metrics.slow.get(), 2);
        assert_eq!(metrics.slow_suppressed.get(), 1);
        let bytes = buffer.0.lock().unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(text.contains("\"event\":\"slow_operation\""));
        assert!(text.contains("\"command\":\"UNKNOWN\""));
        assert!(text.contains("\"error\":true"));
        assert!(!text.contains("private"));
    }
}

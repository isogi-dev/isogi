use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::cache::CacheStats;

/// Fixed latency histogram buckets in seconds (0.25 ms -> 5 s).
const BUCKET_BOUNDS_SECS: [f64; 13] = [
    0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0,
];

/// Lock-free fixed-bucket Prometheus histogram.
pub struct LatencyHistogram {
    buckets: [AtomicU64; 13],
    count: AtomicU64,
    sum_nanos: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_nanos: AtomicU64::new(0),
        }
    }
}

impl LatencyHistogram {
    pub fn observe(&self, elapsed: Duration) {
        let secs = elapsed.as_secs_f64();
        let nanos = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        for (i, &bound) in BUCKET_BOUNDS_SECS.iter().enumerate() {
            if secs <= bound {
                self.buckets[i].fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    fn write_prometheus(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} histogram");
        let mut cumulative = 0u64;
        for (i, &bound) in BUCKET_BOUNDS_SECS.iter().enumerate() {
            cumulative += self.buckets[i].load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {cumulative}");
        }
        let count = self.count.load(Ordering::Relaxed);
        let sum_secs = self.sum_nanos.load(Ordering::Relaxed) as f64 / 1_000_000_000.0;
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "{name}_sum {sum_secs:.6}");
        let _ = writeln!(out, "{name}_count {count}");
    }
}

/// Process-local lock-free Prometheus metrics registry.
#[derive(Default)]
pub struct Metrics {
    pub ingest_requests_total: AtomicU64,
    pub ingest_events_accepted_total: AtomicU64,
    pub ingest_events_dropped_late_total: AtomicU64,
    pub ingest_events_deduped_total: AtomicU64,
    pub ingest_errors_total: AtomicU64,
    pub online_requests_total: AtomicU64,
    pub online_keys_total: AtomicU64,
    pub online_stale_total: AtomicU64,
    pub offline_requests_total: AtomicU64,
    pub offline_rows_total: AtomicU64,
    pub offline_stale_total: AtomicU64,
    pub outbox_drained_rows_total: AtomicU64,
    pub outbox_drain_errors_total: AtomicU64,
    pub dedup_pruned_total: AtomicU64,
    pub ingest_duration_seconds: LatencyHistogram,
    pub online_duration_seconds: LatencyHistogram,
    pub offline_duration_seconds: LatencyHistogram,
}

impl Metrics {
    pub fn render_prometheus(
        &self,
        outbox_pending: Option<i64>,
        cache_stats: Option<CacheStats>,
    ) -> String {
        let mut out = String::with_capacity(2048);

        write_counter(
            &mut out,
            "isogi_ingest_requests_total",
            "Total POST /v1/ingest requests.",
            self.ingest_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_ingest_events_accepted_total",
            "Total events accepted into the streaming engine.",
            self.ingest_events_accepted_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_ingest_events_dropped_late_total",
            "Total events dropped because they fell outside the rolling window.",
            self.ingest_events_dropped_late_total
                .load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_ingest_events_deduped_total",
            "Total duplicate events skipped via event_id deduplication.",
            self.ingest_events_deduped_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_ingest_errors_total",
            "Total failed ingest requests.",
            self.ingest_errors_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_online_requests_total",
            "Total POST /v1/features/online requests.",
            self.online_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_online_keys_total",
            "Total entity keys requested from online serving.",
            self.online_keys_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_online_stale_total",
            "Total online feature rows flagged stale by view ttl or request max_age.",
            self.online_stale_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_offline_requests_total",
            "Total POST /v1/features/offline requests.",
            self.offline_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_offline_rows_total",
            "Total entity-timestamp rows queried from offline serving.",
            self.offline_rows_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_offline_stale_total",
            "Total offline feature rows flagged stale by view ttl or request max_age.",
            self.offline_stale_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_outbox_drained_rows_total",
            "Total offline_outbox rows drained to the offline store.",
            self.outbox_drained_rows_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_outbox_drain_errors_total",
            "Total background offline_outbox drain errors.",
            self.outbox_drain_errors_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "isogi_dedup_pruned_total",
            "Total expired ingest_dedup rows pruned by DEDUP_RETENTION.",
            self.dedup_pruned_total.load(Ordering::Relaxed),
        );

        if let Some(pending) = outbox_pending {
            write_gauge(
                &mut out,
                "isogi_offline_outbox_pending",
                "Current number of rows waiting in Postgres offline_outbox.",
                pending.max(0) as u64,
            );
        }

        match cache_stats {
            Some(s) => {
                write_gauge(
                    &mut out,
                    "isogi_read_cache_enabled",
                    "Whether the in-memory read-through cache is enabled (1 or 0).",
                    u64::from(s.enabled),
                );
                write_gauge(
                    &mut out,
                    "isogi_read_cache_entries",
                    "Current entries stored in the in-memory read-through cache.",
                    s.entries as u64,
                );
                write_counter(
                    &mut out,
                    "isogi_read_cache_hits_total",
                    "Total read-through cache hits.",
                    s.hits,
                );
                write_counter(
                    &mut out,
                    "isogi_read_cache_misses_total",
                    "Total read-through cache misses.",
                    s.misses,
                );
                write_counter(
                    &mut out,
                    "isogi_read_cache_evictions_total",
                    "Total read-through cache evictions.",
                    s.evictions,
                );
            }
            None => {
                write_gauge(
                    &mut out,
                    "isogi_read_cache_enabled",
                    "Whether the in-memory read-through cache is enabled (1 or 0).",
                    0,
                );
            }
        }

        self.ingest_duration_seconds.write_prometheus(
            &mut out,
            "isogi_ingest_duration_seconds",
            "POST /v1/ingest latency in seconds.",
        );
        self.online_duration_seconds.write_prometheus(
            &mut out,
            "isogi_online_duration_seconds",
            "POST /v1/features/online latency in seconds.",
        );
        self.offline_duration_seconds.write_prometheus(
            &mut out,
            "isogi_offline_duration_seconds",
            "POST /v1/features/offline latency in seconds.",
        );

        out
    }
}

fn write_counter(out: &mut String, name: &str, help: &str, value: u64) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} counter");
    let _ = writeln!(out, "{name} {value}");
}

fn write_gauge(out: &mut String, name: &str, help: &str, value: u64) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    let _ = writeln!(out, "{name} {value}");
}

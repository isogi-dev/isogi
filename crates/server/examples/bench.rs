use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use isogi_core::{FeatureConfig, IngestEvent};
use isogi_engine::StreamingEngine;
use isogi_server::{AppState, build_router};
use serde_json::{Value, json};
use tower::ServiceExt;

const BENCH_VIEW: &str = "bench_transactions_1h";
const BASE_TS_MS: i64 = 1_797_681_600_000; // 2026-12-19T12:00:00Z

fn database_url() -> String {
    std::env::var("BENCH_DATABASE_URL")
        .or_else(|_| std::env::var("TEST_DATABASE_URL"))
        .or_else(|_| std::env::var("DATABASE_URL"))
        .expect("set BENCH_DATABASE_URL, TEST_DATABASE_URL, or DATABASE_URL")
}

fn bench_config() -> FeatureConfig {
    FeatureConfig::from_yaml_str(&format!(
        r#"
project: bench
entities:
  - name: user_id
    value_type: string
feature_views:
  - name: {BENCH_VIEW}
    entity: user_id
    tile_size: 1m
    features:
      - name: txn_count_1h
        aggregation: count
        field: amount
        window: 1h
      - name: txn_sum_1h
        aggregation: sum
        field: amount
        window: 1h
"#
    ))
    .expect("valid bench config")
}

fn percentile(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_us.len() - 1) as f64 * p).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

fn format_stats(
    label: &str,
    latencies: &mut [Duration],
    total_items: usize,
    total_elapsed: Duration,
) {
    let mut ms: Vec<f64> = latencies.iter().map(|d| d.as_secs_f64() * 1000.0).collect();
    ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let secs = total_elapsed.as_secs_f64();
    let throughput = if secs > 0.0 {
        total_items as f64 / secs
    } else {
        0.0
    };
    println!(
        "{label:<42} | {throughput:>10.0}/s | p50={:>6.2}ms | p95={:>6.2}ms | p99={:>6.2}ms",
        percentile(&ms, 0.50),
        percentile(&ms, 0.95),
        percentile(&ms, 0.99),
    );
}

async fn send_json(app: Router, uri: &str, payload: &[u8]) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(payload.to_vec()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn cleanup_bench_view(db_url: &str) {
    let online = isogi_store_online::OnlineStore::connect(db_url)
        .await
        .unwrap();
    online.migrate().await.unwrap();
    let pool = online.pool();
    sqlx::query("DELETE FROM online_features WHERE feature_view = $1")
        .bind(BENCH_VIEW)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM engine_tile_state WHERE feature_view = $1")
        .bind(BENCH_VIEW)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM offline_outbox WHERE feature_view = $1")
        .bind(BENCH_VIEW)
        .execute(pool)
        .await
        .unwrap();
}

fn bench_engine_only(
    cfg: &FeatureConfig,
    total_events: usize,
    batch_size: usize,
    num_entities: usize,
) {
    let mut engine = StreamingEngine::new(cfg).unwrap();
    let mut events = Vec::with_capacity(batch_size);
    let mut latencies = Vec::with_capacity(total_events / batch_size);

    let start = Instant::now();
    let mut sent = 0usize;
    while sent < total_events {
        events.clear();
        let n = batch_size.min(total_events - sent);
        for j in 0..n {
            let idx = sent + j;
            let mut values = BTreeMap::new();
            values.insert("amount".to_string(), (idx % 500) as f64 + 1.0);
            events.push(IngestEvent {
                event_id: None,
                feature_view: Some(BENCH_VIEW.to_string()),
                entity_key: format!("user_{}", idx % num_entities),
                // Spread across 10 minutes so each entity builds multiple 1m tiles.
                timestamp: BASE_TS_MS + ((idx % 600) as i64) * 1_000,
                values,
                attributes: BTreeMap::new(),
            });
        }
        let t0 = Instant::now();
        let _ = engine.apply_batch(&events).unwrap();
        latencies.push(t0.elapsed());
        sent += n;
    }
    let elapsed = start.elapsed();
    format_stats(
        &format!("engine-only (batch={batch_size}, {num_entities} users)"),
        &mut latencies,
        total_events,
        elapsed,
    );
}

#[tokio::main]
async fn main() {
    let db_url = database_url();
    let cfg = bench_config();
    let num_entities = 1_000usize;

    let tmp_dir = std::env::temp_dir().join(format!("isogi-bench-{}", std::process::id()));
    let duckdb_path: PathBuf = tmp_dir.join("bench.duckdb");
    let _ = std::fs::remove_dir_all(&tmp_dir);

    println!("Isogi v0.1 Initial Benchmark (in-process Axum + live Postgres + disk DuckDB)");
    println!("DuckDB file: {}", duckdb_path.display());
    println!("{:-<96}", "");
    println!(
        "{:<42} | {:>12} | {:>10} | {:>10} | {:>10}",
        "benchmark", "throughput", "p50", "p95", "p99"
    );
    println!("{:-<96}", "");

    // 1. Pure in-memory engine throughput (no Postgres / DuckDB / JSON).
    bench_engine_only(&cfg, 50_000, 100, num_entities);
    bench_engine_only(&cfg, 50_000, 1_000, num_entities);

    // 2. End-to-end ingest across batch sizes (fresh DB rows + DuckDB file per run).
    let mut final_app: Option<Router> = None;
    let mut final_state: Option<AppState> = None;
    for (total_events, batch_size) in [
        (200usize, 1usize),
        (2_000, 10),
        (5_000, 100),
        (10_000, 1_000),
    ] {
        cleanup_bench_view(&db_url).await;
        let _ = std::fs::remove_file(&duckdb_path);
        let state = AppState::init(cfg.clone(), &db_url, Some(&duckdb_path))
            .await
            .expect("init AppState");
        let app = build_router(state.clone());

        // Pre-build serialized JSON batch payloads so payload generation isn't counted.
        let mut payloads = Vec::new();
        let mut sent = 0usize;
        while sent < total_events {
            let n = batch_size.min(total_events - sent);
            let events: Vec<Value> = (0..n)
                .map(|j| {
                    let idx = sent + j;
                    json!({
                        "entity_key": format!("user_{}", idx % num_entities),
                        "timestamp": BASE_TS_MS + ((idx / num_entities) as i64) * 60_000 + ((idx % 60) as i64) * 1_000,
                        "values": { "amount": (idx % 500) as f64 + 1.0 }
                    })
                })
                .collect();
            payloads.push(serde_json::to_vec(&json!({ "events": events })).unwrap());
            sent += n;
        }

        // Warmup 1 request
        let (st, _) = send_json(app.clone(), "/v1/ingest", &payloads[0]).await;
        assert_eq!(st, StatusCode::OK);

        let mut latencies = Vec::with_capacity(payloads.len());
        let start = Instant::now();
        for payload in payloads.iter().skip(1) {
            let t0 = Instant::now();
            let (st, body) = send_json(app.clone(), "/v1/ingest", payload).await;
            assert_eq!(st, StatusCode::OK, "ingest error: {body}");
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        let counted_events = total_events.saturating_sub(batch_size);
        format_stats(
            &format!("e2e /v1/ingest (batch={batch_size})"),
            &mut latencies,
            counted_events,
            elapsed,
        );
        final_app = Some(app);
        final_state = Some(state);
    }

    let app = final_app.unwrap();
    let final_state = final_state.unwrap();

    // Drain outbox into DuckDB so offline ASOF benchmarks query the full 10,000-row history.
    let drained_t0 = Instant::now();
    let drained = final_state.drain_outbox_once().await.expect("drain outbox");
    let drain_ms = drained_t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "{:<42} | {:>10.0}/s | {:>31}",
        format!("outbox drain -> DuckDB ({drained} rows)"),
        drained as f64 / (drain_ms / 1000.0).max(1e-6),
        format!("total={drain_ms:.2}ms"),
    );

    // 3. Online serving against the 10,000-event / 1,000-entity Postgres table.
    for keys_per_req in [1usize, 10, 100] {
        let reqs = 300usize;
        let payloads: Vec<Vec<u8>> = (0..reqs)
            .map(|r| {
                let keys: Vec<String> = (0..keys_per_req)
                    .map(|k| format!("user_{}", (r * keys_per_req + k) % num_entities))
                    .collect();
                serde_json::to_vec(&json!({
                    "feature_view": BENCH_VIEW,
                    "entity_keys": keys
                }))
                .unwrap()
            })
            .collect();

        // Warmup
        for p in payloads.iter().take(10) {
            let (st, _) = send_json(app.clone(), "/v1/features/online", p).await;
            assert_eq!(st, StatusCode::OK);
        }

        let mut latencies = Vec::with_capacity(reqs);
        let start = Instant::now();
        for p in &payloads {
            let t0 = Instant::now();
            let (st, body) = send_json(app.clone(), "/v1/features/online", p).await;
            assert_eq!(st, StatusCode::OK, "online error: {body}");
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        format_stats(
            &format!("e2e /v1/features/online ({keys_per_req} keys/req)"),
            &mut latencies,
            reqs,
            elapsed,
        );
    }

    // 4. Offline point-in-time ASOF LEFT JOIN against the 10,000-row DuckDB table.
    for rows_per_req in [100usize, 1_000] {
        let reqs = 10usize;
        let rows: Vec<Value> = (0..rows_per_req)
            .map(|i| {
                json!({
                    "entity_key": format!("user_{}", i % num_entities),
                    "timestamp": BASE_TS_MS + 5 * 60_000
                })
            })
            .collect();
        let payload = serde_json::to_vec(&json!({
            "feature_view": BENCH_VIEW,
            "rows": rows
        }))
        .unwrap();

        // Warmup
        let (st, _) = send_json(app.clone(), "/v1/features/offline", &payload).await;
        assert_eq!(st, StatusCode::OK);

        let mut latencies = Vec::with_capacity(reqs);
        let start = Instant::now();
        for _ in 0..reqs {
            let t0 = Instant::now();
            let (st, body) = send_json(app.clone(), "/v1/features/offline", &payload).await;
            assert_eq!(st, StatusCode::OK, "offline error: {body}");
            latencies.push(t0.elapsed());
        }
        let elapsed = start.elapsed();
        format_stats(
            &format!("e2e /v1/features/offline ({rows_per_req} rows/req)"),
            &mut latencies,
            reqs * rows_per_req,
            elapsed,
        );
    }

    println!("{:-<96}", "");
    println!(
        "Notes: ingest/offline report events/sec (or rows/sec); online reports req/sec (QPS)."
    );

    // Clean up benchmark data.
    cleanup_bench_view(&db_url).await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

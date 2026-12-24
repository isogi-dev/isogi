use std::path::PathBuf;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use isogi_core::{FeatureConfig, IngestResponse, OfflineFeaturesResponse, OnlineFeaturesResponse};
use isogi_server::{AppState, build_router};
use serde_json::{Value, json};
use tower::ServiceExt;

fn test_database_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .expect("set TEST_DATABASE_URL or DATABASE_URL to run Postgres end-to-end tests")
}

fn sample_config() -> FeatureConfig {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let cfg_path = manifest_dir.join("../../features.yaml");
    FeatureConfig::from_path(&cfg_path).expect("sample features.yaml must parse")
}

async fn send_json(
    app: axum::Router,
    method: &str,
    uri: &str,
    payload: Option<Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    let body = match payload {
        Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
        None => Body::empty(),
    };
    let resp = app.oneshot(builder.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn mvp_e2e_ingest_online_offline_and_recovery() {
    let _guard = TEST_LOCK.lock().await;
    let db_url = test_database_url();
    let cfg = sample_config();

    // Clean tables BEFORE AppState::init so no prior tile checkpoints are loaded into memory.
    sqlx_cleanup(&db_url).await;

    let state = AppState::init(cfg.clone(), &db_url, None)
        .await
        .expect("init AppState with Postgres + DuckDB");

    let app = build_router(state.clone());

    // 1. Health check
    let (status, health) = send_json(app.clone(), "GET", "/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["status"], "ok");

    // 2. Ingest 5 events across 2 users (4 within 1h for user_1, 1 for user_2).
    let ingest_payload = json!({
        "events": [
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:00:00Z", "values": { "amount": 10.0 } },
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:10:00Z", "values": { "amount": 25.5 } },
            { "entity_key": "user_2", "timestamp": "2026-12-19T12:15:00Z", "values": { "amount": 100.0 } },
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:20:00Z", "values": { "amount": 14.5 } },
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:30:00Z", "values": { "amount": 50.0 } }
        ]
    });

    let (status, body) = send_json(app.clone(), "POST", "/v1/ingest", Some(ingest_payload)).await;
    assert_eq!(status, StatusCode::OK, "ingest failed: {body}");
    let ingest_resp: IngestResponse = serde_json::from_value(body).unwrap();
    assert_eq!(ingest_resp.accepted, 5);
    assert_eq!(ingest_resp.dropped_late, 0);
    assert_eq!(ingest_resp.updated_entities, 2);
    assert_eq!(ingest_resp.offline_rows_queued, 5);

    // 2b. Verify rows are durably queued in Postgres outbox before draining to DuckDB.
    let (status, health_pending) = send_json(app.clone(), "GET", "/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health_pending["offline_outbox_pending"], 5);

    let drained = state.drain_outbox_once().await.expect("drain outbox");
    assert_eq!(drained, 5);
    let (status, health_clear) = send_json(app.clone(), "GET", "/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health_clear["offline_outbox_pending"], 0);
    assert_eq!(state.offline.row_count("user_transactions_1h").unwrap(), 5);

    // 3. Query online features from Postgres (including an unknown user).
    let online_req = json!({
        "feature_view": "user_transactions_1h",
        "entity_keys": ["user_1", "user_2", "unknown_user"]
    });
    let (status, body) =
        send_json(app.clone(), "POST", "/v1/features/online", Some(online_req)).await;
    assert_eq!(status, StatusCode::OK, "online query failed: {body}");
    let online_resp: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(online_resp.results.len(), 3);

    assert_eq!(online_resp.results[0].entity_key, "user_1");
    assert_eq!(
        online_resp.results[0].features.get("txn_count_1h"),
        Some(&Some(4.0))
    );
    assert_eq!(
        online_resp.results[0].features.get("txn_sum_1h"),
        Some(&Some(100.0))
    );

    assert_eq!(online_resp.results[1].entity_key, "user_2");
    assert_eq!(
        online_resp.results[1].features.get("txn_count_1h"),
        Some(&Some(1.0))
    );
    assert_eq!(
        online_resp.results[1].features.get("txn_sum_1h"),
        Some(&Some(100.0))
    );

    assert_eq!(online_resp.results[2].entity_key, "unknown_user");
    assert_eq!(online_resp.results[2].event_ts_ms, None);
    assert_eq!(
        online_resp.results[2].features.get("txn_count_1h"),
        Some(&None)
    );

    // 4. Query offline point-in-time (ASOF JOIN) features from DuckDB.
    let offline_req = json!({
        "feature_view": "user_transactions_1h",
        "rows": [
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:12:00Z" },
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:25:00Z" },
            { "entity_key": "user_1", "timestamp": "2026-12-19T11:55:00Z" }
        ]
    });
    let (status, body) = send_json(app, "POST", "/v1/features/offline", Some(offline_req)).await;
    assert_eq!(status, StatusCode::OK, "offline query failed: {body}");
    let offline_resp: OfflineFeaturesResponse = serde_json::from_value(body).unwrap();

    // At 12:12 only events at 12:00 (10.0) and 12:10 (25.5) had happened.
    assert_eq!(
        offline_resp.results[0].features.get("txn_count_1h"),
        Some(&Some(2.0))
    );
    assert_eq!(
        offline_resp.results[0].features.get("txn_sum_1h"),
        Some(&Some(35.5))
    );
    // At 12:25 events at 12:00, 12:10, 12:20 (50.0) had happened.
    assert_eq!(
        offline_resp.results[1].features.get("txn_count_1h"),
        Some(&Some(3.0))
    );
    assert_eq!(
        offline_resp.results[1].features.get("txn_sum_1h"),
        Some(&Some(50.0))
    );
    // At 11:55 no events had happened yet (leak-free).
    assert_eq!(offline_resp.results[2].feature_ts_ms, None);

    // 5. Simulate restart: fresh AppState restores tile checkpoints from Postgres.
    let restarted = AppState::init(cfg, &db_url, None)
        .await
        .expect("reinit AppState from Postgres checkpoints");
    let restarted_app = build_router(restarted);

    let followup = json!({
        "events": [
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:40:00Z", "values": { "amount": 25.0 } }
        ]
    });
    let (status, body) =
        send_json(restarted_app.clone(), "POST", "/v1/ingest", Some(followup)).await;
    assert_eq!(status, StatusCode::OK, "followup ingest failed: {body}");

    let online_req2 = json!({
        "feature_view": "user_transactions_1h",
        "entity_keys": ["user_1"]
    });
    let (status, body) = send_json(
        restarted_app,
        "POST",
        "/v1/features/online",
        Some(online_req2),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let online_resp2: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(
        online_resp2.results[0].features.get("txn_count_1h"),
        Some(&Some(5.0))
    );
    assert_eq!(
        online_resp2.results[0].features.get("txn_sum_1h"),
        Some(&Some(125.0))
    );
}

#[tokio::test]
async fn read_cache_write_through_miss_fill_and_subset_safety() {
    let _guard = TEST_LOCK.lock().await;
    let db_url = test_database_url();
    let view_name = "cache_test_transactions_1h";
    let cfg = FeatureConfig::from_yaml_str(&format!(
        r#"
project: cache_test
entities:
  - name: user_id
    value_type: string
feature_views:
  - name: {view_name}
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
    .expect("valid cache test config");
    sqlx_cleanup_view(&db_url, view_name).await;

    // 1. Write-through cache populated on ingest.
    let state = AppState::init_with_cache(cfg.clone(), &db_url, None, Some(1_024))
        .await
        .expect("init AppState with read cache");
    let app = build_router(state);

    let ingest_payload = json!({
        "events": [
            { "entity_key": "user_1", "timestamp": "2026-12-19T12:00:00Z", "values": { "amount": 42.0 } }
        ]
    });
    let (status, _) = send_json(app.clone(), "POST", "/v1/ingest", Some(ingest_payload)).await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = send_json(
        app.clone(),
        "POST",
        "/v1/features/online",
        Some(json!({
            "feature_view": view_name,
            "entity_keys": ["user_1", "unknown_user"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let resp: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(
        resp.results[0].features.get("txn_sum_1h"),
        Some(&Some(42.0))
    );
    assert_eq!(resp.results[1].event_ts_ms, None);

    let (_, health) = send_json(app, "GET", "/health", None).await;
    assert_eq!(health["read_cache"]["enabled"], true);
    assert_eq!(health["read_cache"]["hits"], 1);
    assert_eq!(health["read_cache"]["misses"], 1);
    // Only positive hits are cached (unknown_user must not occupy a slot).
    assert_eq!(health["read_cache"]["entries"], 1);

    // 2. Restart with an empty cache: subset query must still fill full vector from Postgres.
    let restarted = AppState::init_with_cache(cfg, &db_url, None, Some(1_024))
        .await
        .expect("reinit AppState with empty read cache");
    let restarted_app = build_router(restarted);

    let (status, body) = send_json(
        restarted_app.clone(),
        "POST",
        "/v1/features/online",
        Some(json!({
            "feature_view": view_name,
            "entity_keys": ["user_1"],
            "features": ["txn_count_1h"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let sub: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(sub.results[0].features.len(), 1);
    assert_eq!(
        sub.results[0].features.get("txn_count_1h"),
        Some(&Some(1.0))
    );

    // Subsequent full query must hit cache and still return the exact txn_sum_1h.
    let (status, body) = send_json(
        restarted_app.clone(),
        "POST",
        "/v1/features/online",
        Some(json!({
            "feature_view": view_name,
            "entity_keys": ["user_1"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let full: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(
        full.results[0].features.get("txn_count_1h"),
        Some(&Some(1.0))
    );
    assert_eq!(
        full.results[0].features.get("txn_sum_1h"),
        Some(&Some(42.0))
    );

    let (_, health2) = send_json(restarted_app, "GET", "/health", None).await;
    assert_eq!(health2["read_cache"]["misses"], 1);
    assert_eq!(health2["read_cache"]["hits"], 1);
    assert_eq!(health2["read_cache"]["entries"], 1);

    sqlx_cleanup_view(&db_url, view_name).await;
}

#[tokio::test]
async fn dedup_fraud_aggs_and_prometheus_metrics() {
    let _guard = TEST_LOCK.lock().await;
    let db_url = test_database_url();
    let view_name = "fraud_dedup_metrics_1h";
    let cfg = FeatureConfig::from_yaml_str(&format!(
        r#"
project: fraud_test
entities:
  - name: user_id
    value_type: string
feature_views:
  - name: {view_name}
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
      - name: txn_max_1h
        aggregation: max
        field: amount
        window: 1h
      - name: high_value_sum_1h
        aggregation: sum
        field: amount
        window: 1h
        where:
          amount: {{ gte: 100.0 }}
          status: "declined"
      - name: distinct_merchants_1h
        aggregation: approx_distinct
        field: merchant_id
        window: 1h
"#
    ))
    .expect("valid fraud config");
    sqlx_cleanup_view(&db_url, view_name).await;

    let state = AppState::init(cfg, &db_url, None)
        .await
        .expect("init AppState");
    let baseline_pending = state
        .online
        .pending_outbox_count()
        .await
        .expect("count baseline outbox");
    let app = build_router(state);

    // First batch includes a duplicate event_id within the same request.
    let batch1 = json!({
        "events": [
            { "event_id": "e1", "entity_key": "alice", "timestamp": "2026-12-23T10:00:00Z", "values": { "amount": 50.0 }, "attributes": { "merchant_id": "m1", "status": "approved" } },
            { "event_id": "e1", "entity_key": "alice", "timestamp": "2026-12-23T10:00:00Z", "values": { "amount": 50.0 }, "attributes": { "merchant_id": "m1", "status": "approved" } },
            { "event_id": "e2", "entity_key": "alice", "timestamp": "2026-12-23T10:05:00Z", "values": { "amount": 200.0 }, "attributes": { "merchant_id": "m2", "status": "declined" } }
        ]
    });
    let (status, body) = send_json(app.clone(), "POST", "/v1/ingest", Some(batch1)).await;
    assert_eq!(status, StatusCode::OK, "batch1 failed: {body}");
    let r1: IngestResponse = serde_json::from_value(body).unwrap();
    assert_eq!(r1.accepted, 2);
    assert_eq!(r1.deduped, 1);

    // Retry of e2 + new e3: e2 must be skipped via durable Postgres ingest_dedup.
    let batch2 = json!({
        "events": [
            { "event_id": "e2", "entity_key": "alice", "timestamp": "2026-12-23T10:05:00Z", "values": { "amount": 200.0 }, "attributes": { "merchant_id": "m2", "status": "declined" } },
            { "event_id": "e3", "entity_key": "alice", "timestamp": "2026-12-23T10:10:00Z", "values": { "amount": 300.0 }, "attributes": { "merchant_id": "m3", "status": "declined" } }
        ]
    });
    let (status, body) = send_json(app.clone(), "POST", "/v1/ingest", Some(batch2)).await;
    assert_eq!(status, StatusCode::OK, "batch2 failed: {body}");
    let r2: IngestResponse = serde_json::from_value(body).unwrap();
    assert_eq!(r2.accepted, 1);
    assert_eq!(r2.deduped, 1);

    // All-duplicate batch must return cleanly with zero updates.
    let dup_only = json!({
        "events": [
            { "event_id": "e1", "entity_key": "alice", "timestamp": "2026-12-23T10:00:00Z", "values": { "amount": 50.0 } }
        ]
    });
    let (status, body) = send_json(app.clone(), "POST", "/v1/ingest", Some(dup_only)).await;
    assert_eq!(status, StatusCode::OK);
    let r3: IngestResponse = serde_json::from_value(body).unwrap();
    assert_eq!(r3.accepted, 0);
    assert_eq!(r3.deduped, 1);

    // Verify online values have no double-counting.
    let (status, body) = send_json(
        app.clone(),
        "POST",
        "/v1/features/online",
        Some(json!({ "feature_view": view_name, "entity_keys": ["alice"] })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let online: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    let f = &online.results[0].features;
    assert_eq!(f.get("txn_count_1h"), Some(&Some(3.0)));
    assert_eq!(f.get("txn_sum_1h"), Some(&Some(550.0)));
    assert_eq!(f.get("txn_max_1h"), Some(&Some(300.0)));
    assert_eq!(f.get("high_value_sum_1h"), Some(&Some(500.0)));
    assert_eq!(f.get("distinct_merchants_1h"), Some(&Some(3.0)));

    // Verify Prometheus /metrics exposition.
    let req = Request::builder()
        .method("GET")
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(ct.starts_with("text/plain"));
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(text.contains("isogi_ingest_events_accepted_total 3"));
    assert!(text.contains("isogi_ingest_events_deduped_total 3"));
    assert!(text.contains("isogi_online_requests_total 1"));
    assert!(
        text.contains(&format!(
            "isogi_offline_outbox_pending {}",
            baseline_pending + 3
        )),
        "expected isogi_offline_outbox_pending {}, got:\n{text}",
        baseline_pending + 3
    );
    assert!(text.contains("isogi_ingest_duration_seconds_bucket{le=\"+Inf\"} 3"));

    sqlx_cleanup_view(&db_url, view_name).await;
}

#[tokio::test]
async fn batch_online_ttl_freshness_and_dedup_pruning() {
    let _guard = TEST_LOCK.lock().await;
    let db_url = test_database_url();
    let v1 = "batch_ttl_v1";
    let v2 = "batch_ttl_v2";
    let cfg = FeatureConfig::from_yaml_str(&format!(
        r#"
project: batch_ttl_test
entities:
  - name: user_id
    value_type: string
feature_views:
  - name: {v1}
    entity: user_id
    tile_size: 1m
    ttl: 5m
    features:
      - name: txn_count_1h
        aggregation: count
        field: amount
        window: 1h
  - name: {v2}
    entity: user_id
    tile_size: 1m
    features:
      - name: txn_sum_1h
        aggregation: sum
        field: amount
        window: 1h
"#
    ))
    .expect("valid multi-view config");
    sqlx_cleanup_view(&db_url, v1).await;
    sqlx_cleanup_view(&db_url, v2).await;

    let state = AppState::init_with_cache(cfg, &db_url, None, Some(1_024))
        .await
        .expect("init AppState");
    let app = build_router(state.clone());

    // Old timestamp (2020) guarantees TTL staleness on online read.
    let ingest_payload = json!({
        "events": [
            { "event_id": "d1", "feature_view": v1, "entity_key": "u1", "timestamp": "2020-01-01T00:00:00Z", "values": { "amount": 10.0 } },
            { "event_id": "d2", "feature_view": v2, "entity_key": "u1", "timestamp": "2020-01-01T00:00:00Z", "values": { "amount": 75.0 } }
        ]
    });
    let (status, body) = send_json(app.clone(), "POST", "/v1/ingest", Some(ingest_payload)).await;
    assert_eq!(status, StatusCode::OK, "ingest failed: {body}");

    // 1. Multi-view batch online read in ONE call (v1 has ttl: 5m -> flagged stale; v2 has no ttl -> fresh).
    let (status, body) = send_json(
        app.clone(),
        "POST",
        "/v1/features/online/batch",
        Some(json!({
            "entity_keys": ["u1", "missing"],
            "views": [
                { "feature_view": v1 },
                { "feature_view": v2 }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "batch online failed: {body}");
    let batch: isogi_core::OnlineBatchResponse = serde_json::from_value(body).unwrap();
    assert_eq!(batch.results.len(), 2);
    assert_eq!(batch.results[0].feature_view, v1);
    assert_eq!(batch.results[0].results[0].stale, Some(true));
    assert_eq!(
        batch.results[0].results[0].features.get("txn_count_1h"),
        Some(&Some(1.0))
    );
    assert_eq!(batch.results[1].feature_view, v2);
    assert_eq!(batch.results[1].results[0].stale, None);
    assert_eq!(
        batch.results[1].results[0].features.get("txn_sum_1h"),
        Some(&Some(75.0))
    );
    assert_eq!(batch.results[0].results[1].event_ts_ms, None);

    // 2. Per-request max_age override + null_if_stale masks stale values cleanly.
    let (status, body) = send_json(
        app.clone(),
        "POST",
        "/v1/features/online",
        Some(json!({
            "feature_view": v2,
            "entity_keys": ["u1"],
            "max_age": "1m",
            "null_if_stale": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "max_age override failed: {body}");
    let overridden: OnlineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(overridden.results[0].stale, Some(true));
    assert_eq!(
        overridden.results[0].features.get("txn_sum_1h"),
        Some(&None)
    );

    // 3. Prometheus exposes isogi_online_stale_total >= 2.
    let req = Request::builder()
        .method("GET")
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        text.contains("isogi_online_stale_total 2"),
        "metrics:\n{text}"
    );

    // 4. DEDUP pruning deletes expired rows cleanly.
    let pruned = state.online.prune_dedup_older_than_secs(0.0).await.unwrap();
    assert!(
        pruned >= 2,
        "expected at least 2 pruned dedup rows, got {pruned}"
    );

    sqlx_cleanup_view(&db_url, v1).await;
    sqlx_cleanup_view(&db_url, v2).await;
}

async fn sqlx_cleanup(db_url: &str) {
    sqlx_cleanup_view(db_url, "user_transactions_1h").await;
}

async fn sqlx_cleanup_view(db_url: &str, view_name: &str) {
    let online = isogi_store_online::OnlineStore::connect(db_url)
        .await
        .expect("connect Postgres for cleanup");
    online
        .migrate()
        .await
        .expect("migrate Postgres before cleanup");
    let pool = online.pool();
    sqlx::query("DELETE FROM online_features WHERE feature_view = $1")
        .bind(view_name)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM engine_tile_state WHERE feature_view = $1")
        .bind(view_name)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM offline_outbox WHERE feature_view = $1")
        .bind(view_name)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM ingest_dedup WHERE feature_view = $1")
        .bind(view_name)
        .execute(pool)
        .await
        .unwrap();
}

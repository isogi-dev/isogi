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

#[tokio::test]
async fn mvp_e2e_ingest_online_offline_and_recovery() {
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

async fn sqlx_cleanup(db_url: &str) {
    let online = isogi_store_online::OnlineStore::connect(db_url)
        .await
        .expect("connect Postgres for cleanup");
    online
        .migrate()
        .await
        .expect("migrate Postgres before cleanup");
    let pool = online.pool();
    sqlx::query("DELETE FROM online_features WHERE feature_view = 'user_transactions_1h'")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM engine_tile_state WHERE feature_view = 'user_transactions_1h'")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM offline_outbox WHERE feature_view = 'user_transactions_1h'")
        .execute(pool)
        .await
        .unwrap();
}

use std::fs;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use isogi_core::{FeatureConfig, IngestResponse, OfflineFeaturesResponse};
use isogi_server::{AppState, build_router};
use isogi_store_offline::OfflineStore;
use serde_json::{Value, json};
use tower::ServiceExt;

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
async fn clickhouse_e2e_outbox_asof_parquet_and_join() {
    let Ok(ch_url) = std::env::var("TEST_CLICKHOUSE_URL") else {
        eprintln!("skipping clickhouse_e2e: TEST_CLICKHOUSE_URL not set");
        return;
    };
    let db_url = std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .expect("set TEST_DATABASE_URL or DATABASE_URL alongside TEST_CLICKHOUSE_URL");

    let ch_user = std::env::var("TEST_CLICKHOUSE_USER").ok();
    let ch_pass = std::env::var("TEST_CLICKHOUSE_PASSWORD").ok();
    let ch_db = std::env::var("TEST_CLICKHOUSE_DB").unwrap_or_else(|_| "isogi_test".to_string());
    let ch_table = format!("ch_e2e_{}", std::process::id());
    let view_name = format!("ch_txns_{}", std::process::id());

    let cfg = FeatureConfig::from_yaml_str(&format!(
        r#"
project: ch_e2e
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
    .expect("valid clickhouse config");

    // Clean Postgres rows for this unique view before AppState::init.
    let online = isogi_store_online::OnlineStore::connect(&db_url)
        .await
        .expect("connect Postgres");
    online.migrate().await.expect("migrate Postgres");
    for tbl in ["online_features", "engine_tile_state", "offline_outbox"] {
        sqlx::query(&format!("DELETE FROM {tbl} WHERE feature_view = $1"))
            .bind(&view_name)
            .execute(online.pool())
            .await
            .unwrap();
    }

    let offline =
        OfflineStore::open_clickhouse(&ch_url, &ch_db, &ch_table, ch_user.clone(), ch_pass.clone())
            .expect("connect ClickHouse");
    assert_eq!(offline.backend_name(), "clickhouse");

    let state = AppState::init_with_stores(cfg, &db_url, offline.clone(), None)
        .await
        .expect("init AppState with Postgres + ClickHouse");
    let app = build_router(state.clone());

    let (_, health) = send_json(app.clone(), "GET", "/health", None).await;
    assert_eq!(health["offline_store"], "clickhouse");

    let ingest_payload = json!({
        "events": [
            { "entity_key": "u1", "timestamp": "2026-12-24T10:00:00Z", "values": { "amount": 10.0 } },
            { "entity_key": "u1", "timestamp": "2026-12-24T10:10:00Z", "values": { "amount": 25.5 } },
            { "entity_key": "u2", "timestamp": "2026-12-24T10:15:00Z", "values": { "amount": 100.0 } },
            { "entity_key": "u1", "timestamp": "2026-12-24T10:20:00Z", "values": { "amount": 14.5 } }
        ]
    });
    let (status, body) = send_json(app.clone(), "POST", "/v1/ingest", Some(ingest_payload)).await;
    assert_eq!(status, StatusCode::OK, "ingest failed: {body}");
    let ing: IngestResponse = serde_json::from_value(body).unwrap();
    assert_eq!(ing.accepted, 4);

    let outbox_rows = state.online.fetch_outbox_batch(100).await.unwrap();
    let view_rows: Vec<_> = outbox_rows
        .into_iter()
        .filter(|r| r.update.feature_view == view_name)
        .collect();
    assert_eq!(view_rows.len(), 4);

    // Replay the same batch twice to verify ReplacingMergeTree + FINAL deduplication.
    offline.append_outbox_rows(view_rows.clone()).await.unwrap();
    offline.append_outbox_rows(view_rows.clone()).await.unwrap();
    let ids: Vec<i64> = view_rows.iter().map(|r| r.id).collect();
    state.online.delete_outbox_ids(&ids).await.unwrap();
    assert_eq!(offline.row_count(&view_name).unwrap(), 4);

    // Verify point-in-time ASOF LEFT JOIN over real ClickHouse (including NULL pre-history & unseen entity).
    let offline_req = json!({
        "feature_view": view_name,
        "rows": [
            { "entity_key": "u1", "timestamp": "2026-12-24T10:12:00Z" },
            { "entity_key": "u1", "timestamp": "2026-12-24T10:20:00Z" },
            { "entity_key": "u1", "timestamp": "2026-12-24T09:55:00Z" },
            { "entity_key": "missing", "timestamp": "2026-12-24T10:30:00Z" }
        ]
    });
    let (status, body) = send_json(
        app.clone(),
        "POST",
        "/v1/features/offline",
        Some(offline_req),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "offline ClickHouse query failed: {body}"
    );
    let resp: OfflineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(
        resp.results[0].features.get("txn_count_1h"),
        Some(&Some(2.0))
    );
    assert_eq!(
        resp.results[0].features.get("txn_sum_1h"),
        Some(&Some(35.5))
    );
    assert_eq!(
        resp.results[1].features.get("txn_count_1h"),
        Some(&Some(3.0))
    );
    assert_eq!(
        resp.results[1].features.get("txn_sum_1h"),
        Some(&Some(50.0))
    );
    assert_eq!(resp.results[2].feature_ts_ms, None);
    assert_eq!(resp.results[2].features.get("txn_count_1h"), Some(&None));
    assert_eq!(resp.results[3].feature_ts_ms, None);

    // Same-millisecond tie-break: higher outbox_id must deterministically win via argMax.
    let mut tie_features = std::collections::BTreeMap::new();
    tie_features.insert("txn_count_1h".to_string(), Some(99.0));
    tie_features.insert("txn_sum_1h".to_string(), Some(999.0));
    let tie_row = isogi_core::OutboxRow {
        id: ids.iter().copied().max().unwrap() + 1000,
        update: isogi_core::FeatureUpdate {
            feature_view: view_name.clone(),
            entity_name: "user_id".to_string(),
            entity_key: "u1".to_string(),
            event_ts_ms: 1798107600000, // 2026-12-24T10:20:00Z
            features: tie_features,
        },
    };
    offline.append_outbox_rows(vec![tie_row]).await.unwrap();
    let (status, body) = send_json(
        app,
        "POST",
        "/v1/features/offline",
        Some(json!({
            "feature_view": view_name,
            "rows": [{ "entity_key": "u1", "timestamp": "2026-12-24T10:20:00Z" }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "tie-break query failed: {body}");
    let tie_resp: OfflineFeaturesResponse = serde_json::from_value(body).unwrap();
    assert_eq!(
        tie_resp.results[0].features.get("txn_count_1h"),
        Some(&Some(99.0))
    );
    assert_eq!(
        tie_resp.results[0].features.get("txn_sum_1h"),
        Some(&Some(999.0))
    );

    // Verify Parquet export (FORMAT Parquet) and batch CSV -> Parquet join against real ClickHouse.
    let tmp = std::env::temp_dir().join(format!("isogi_ch_e2e_{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();

    let parquet_path = tmp.join("history.parquet");
    let exported = offline
        .export_parquet(&parquet_path, Some(&view_name))
        .unwrap();
    assert_eq!(exported, 5);
    let raw = fs::read(&parquet_path).unwrap();
    assert!(raw.len() > 8 && &raw[..4] == b"PAR1" && &raw[raw.len() - 4..] == b"PAR1");

    let labels_csv = tmp.join("labels.csv");
    fs::write(
        &labels_csv,
        "user_id,label_ts,is_fraud\n\
         u1,2026-12-24T10:12:00Z,0\n\
         u2,2026-12-24T10:20:00Z,1\n\
         u1,2026-12-24T09:50:00Z,0\n",
    )
    .unwrap();
    let train_parquet = tmp.join("train.parquet");
    let stats = offline
        .join_dataset_file(
            &labels_csv,
            &train_parquet,
            &view_name,
            "user_id",
            "label_ts",
            &["txn_count_1h".to_string(), "txn_sum_1h".to_string()],
        )
        .unwrap();
    assert_eq!(stats.input_rows, 3);
    assert_eq!(stats.matched_rows, 2);
    let train_raw = fs::read(&train_parquet).unwrap();
    assert!(train_raw.len() > 8 && &train_raw[..4] == b"PAR1");

    // Clean up temporary files and Postgres rows.
    let _ = fs::remove_dir_all(&tmp);
    for tbl in ["online_features", "engine_tile_state", "offline_outbox"] {
        sqlx::query(&format!("DELETE FROM {tbl} WHERE feature_view = $1"))
            .bind(&view_name)
            .execute(online.pool())
            .await
            .unwrap();
    }
}

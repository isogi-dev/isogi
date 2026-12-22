pub mod cache;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use cache::OnlineCache;
use isogi_core::{
    FeatureConfig, FsError, FsResult, IngestRequest, IngestResponse, OfflineFeaturesRequest,
    OfflineFeaturesResponse, OnlineFeatureRow, OnlineFeaturesRequest, OnlineFeaturesResponse,
};
use isogi_engine::StreamingEngine;
use isogi_store_offline::OfflineStore;
use isogi_store_online::OnlineStore;
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};

const OUTBOX_DRAIN_BATCH: i64 = 1_000;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<FeatureConfig>,
    pub engine: Arc<Mutex<StreamingEngine>>,
    pub online: OnlineStore,
    pub offline: OfflineStore,
    /// Serializes engine mutation + Postgres commit + rollback so a failed DB commit
    /// can cleanly revert touched entities without racing another concurrent batch.
    ingest_lock: Arc<AsyncMutex<()>>,
    /// Serializes draining so only one worker flushes `offline_outbox` into DuckDB at a time.
    drain_lock: Arc<AsyncMutex<()>>,
    outbox_notify: Arc<Notify>,
    read_cache: Option<Arc<OnlineCache>>,
}

impl AppState {
    pub async fn init(
        config: FeatureConfig,
        database_url: &str,
        duckdb_path: Option<&Path>,
    ) -> FsResult<Self> {
        Self::init_with_cache(config, database_url, duckdb_path, None).await
    }

    pub async fn init_with_cache(
        config: FeatureConfig,
        database_url: &str,
        duckdb_path: Option<&Path>,
        read_cache_max_entries: Option<usize>,
    ) -> FsResult<Self> {
        let offline = match duckdb_path {
            Some(path) => OfflineStore::open(path)?,
            None => match &config.offline_store {
                Some(offline_cfg) => OfflineStore::from_config(offline_cfg)?,
                None => OfflineStore::open_in_memory()?,
            },
        };
        Self::init_with_stores(config, database_url, offline, read_cache_max_entries).await
    }

    pub async fn init_with_stores(
        config: FeatureConfig,
        database_url: &str,
        offline: OfflineStore,
        read_cache_max_entries: Option<usize>,
    ) -> FsResult<Self> {
        config.validate()?;

        let online = OnlineStore::connect(database_url).await?;
        online.migrate().await?;

        let mut engine = StreamingEngine::new(&config)?;
        for view in &config.feature_views {
            let checkpoints = online.load_checkpoints(&view.name).await?;
            engine.restore_checkpoints(checkpoints)?;
        }

        let read_cache = read_cache_max_entries.map(|cap| Arc::new(OnlineCache::new(cap)));

        Ok(Self {
            config: Arc::new(config),
            engine: Arc::new(Mutex::new(engine)),
            online,
            offline,
            ingest_lock: Arc::new(AsyncMutex::new(())),
            drain_lock: Arc::new(AsyncMutex::new(())),
            outbox_notify: Arc::new(Notify::new()),
            read_cache,
        })
    }

    /// Drains all currently pending `offline_outbox` rows from Postgres into DuckDB.
    /// Safe to retry after a crash: DuckDB deduplicates by `outbox_id` before Postgres delete.
    pub async fn drain_outbox_once(&self) -> FsResult<usize> {
        let _guard = self.drain_lock.lock().await;
        let mut total_drained = 0usize;

        loop {
            let batch = self.online.fetch_outbox_batch(OUTBOX_DRAIN_BATCH).await?;
            if batch.is_empty() {
                break;
            }
            let ids: Vec<i64> = batch.iter().map(|r| r.id).collect();
            let count = batch.len();

            self.offline.append_outbox_rows(batch).await?;
            self.online.delete_outbox_ids(&ids).await?;
            total_drained += count;

            if (count as i64) < OUTBOX_DRAIN_BATCH {
                break;
            }
        }

        Ok(total_drained)
    }

    pub fn spawn_outbox_drainer(
        &self,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            // Drain any rows left behind from a prior crash immediately on startup.
            if let Err(err) = state.drain_outbox_once().await {
                eprintln!("outbox startup drain error: {err}");
            }

            let mut tick = tokio::time::interval(OUTBOX_POLL_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    _ = state.outbox_notify.notified() => {}
                    _ = tick.tick() => {}
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }

                if let Err(err) = state.drain_outbox_once().await {
                    eprintln!("outbox drain error: {err}");
                }
            }

            // Final best-effort flush before shutdown completes.
            if let Err(err) = state.drain_outbox_once().await {
                eprintln!("outbox shutdown flush error: {err}");
            }
        })
    }
}

struct ApiError(FsError);

impl From<FsError> for ApiError {
    fn from(value: FsError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self.0 {
            FsError::Config(msg) | FsError::Validation(msg) => (StatusCode::BAD_REQUEST, msg),
            FsError::NotFound(msg) => (StatusCode::NOT_FOUND, msg),
            FsError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg),
        };
        (status, Json(json!({ "error": message }))).into_response()
    }
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/ingest", post(ingest))
        .route("/v1/features/online", post(get_online_features))
        .route("/v1/features/offline", post(get_offline_features))
        .with_state(state)
}

async fn health(State(state): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    state.online.ping().await?;
    let pending = state.online.pending_outbox_count().await?;
    let views: Vec<&str> = state
        .config
        .feature_views
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    let cache_json = match &state.read_cache {
        Some(cache) => {
            let s = cache.stats();
            json!({
                "enabled": s.enabled,
                "entries": s.entries,
                "max_entries": s.max_entries,
                "hits": s.hits,
                "misses": s.misses,
                "evictions": s.evictions,
            })
        }
        None => json!({ "enabled": false }),
    };
    Ok(Json(json!({
        "status": "ok",
        "project": state.config.project,
        "feature_views": views,
        "offline_store": state.offline.backend_name(),
        "offline_outbox_pending": pending,
        "read_cache": cache_json,
    })))
}

async fn ingest(
    State(state): State<AppState>,
    Json(req): Json<IngestRequest>,
) -> Result<Json<IngestResponse>, ApiError> {
    if req.events.is_empty() {
        return Ok(Json(IngestResponse {
            accepted: 0,
            dropped_late: 0,
            updated_entities: 0,
            offline_rows_queued: 0,
        }));
    }

    let (batch_result, offline_rows_queued) = {
        let _ingest_guard = state.ingest_lock.lock().await;

        let (batch_result, rollback) = {
            let mut engine = state
                .engine
                .lock()
                .map_err(|_| FsError::Internal("engine mutex poisoned".into()))?;
            engine.apply_batch_with_rollback(&req.events)?
        };

        // Single Postgres transaction commits online features, tile checkpoints, and outbox rows.
        // If it fails, roll back the in-memory engine so retries never double-count.
        match state
            .online
            .commit_ingest_batch(
                &batch_result.online_updates,
                &batch_result.checkpoints,
                &batch_result.offline_updates,
            )
            .await
        {
            Ok(queued) => {
                // Write-through to cache only after Postgres commit succeeds.
                if let Some(cache) = &state.read_cache {
                    cache.apply_updates(&batch_result.online_updates);
                }
                (batch_result, queued)
            }
            Err(err) => {
                if let Ok(mut engine) = state.engine.lock() {
                    engine.rollback(rollback);
                }
                return Err(err.into());
            }
        }
    };

    state.outbox_notify.notify_one();

    Ok(Json(IngestResponse {
        accepted: batch_result.accepted,
        dropped_late: batch_result.dropped_late,
        updated_entities: batch_result.online_updates.len(),
        offline_rows_queued,
    }))
}

async fn get_online_features(
    State(state): State<AppState>,
    Json(req): Json<OnlineFeaturesRequest>,
) -> Result<Json<OnlineFeaturesResponse>, ApiError> {
    let view = state
        .config
        .feature_view(&req.feature_view)
        .ok_or_else(|| FsError::NotFound(format!("unknown feature_view '{}'", req.feature_view)))?;
    let requested = view.resolve_features(req.features.as_deref())?;

    let results = if let Some(cache) = &state.read_cache {
        let mut results: Vec<Option<OnlineFeatureRow>> = Vec::with_capacity(req.entity_keys.len());
        let mut miss_positions = Vec::new();
        let mut miss_keys = Vec::new();

        for (pos, key) in req.entity_keys.iter().enumerate() {
            if let Some(row) = cache.get(&view.name, key, &requested) {
                results.push(Some(row));
            } else {
                results.push(None);
                miss_positions.push(pos);
                miss_keys.push(key.clone());
            }
        }

        if !miss_keys.is_empty() {
            // Always fetch the full feature set on a cache miss so subset queries never poison
            // the cache with partial feature vectors.
            let all_features: Vec<String> = view.features.iter().map(|f| f.name.clone()).collect();
            let fetched = state
                .online
                .get_online_features(&view.name, &miss_keys, &all_features)
                .await?;
            let is_subset = requested.len() != all_features.len();

            for (pos, mut row) in miss_positions.into_iter().zip(fetched) {
                if let Some(ts) = row.event_ts_ms {
                    cache.put_if_newer(&view.name, &row.entity_key, ts, row.features.clone());
                }
                if is_subset {
                    let mut projected = BTreeMap::new();
                    for name in &requested {
                        projected.insert(name.clone(), row.features.get(name).copied().flatten());
                    }
                    row.features = projected;
                }
                results[pos] = Some(row);
            }
        }

        results.into_iter().flatten().collect()
    } else {
        state
            .online
            .get_online_features(&view.name, &req.entity_keys, &requested)
            .await?
    };

    Ok(Json(OnlineFeaturesResponse {
        feature_view: view.name.clone(),
        entity_name: view.entity.clone(),
        results,
    }))
}

async fn get_offline_features(
    State(state): State<AppState>,
    Json(req): Json<OfflineFeaturesRequest>,
) -> Result<Json<OfflineFeaturesResponse>, ApiError> {
    let view = state
        .config
        .feature_view(&req.feature_view)
        .ok_or_else(|| FsError::NotFound(format!("unknown feature_view '{}'", req.feature_view)))?;
    let requested = view.resolve_features(req.features.as_deref())?;

    let results = state
        .offline
        .asof_join(view.name.clone(), req.rows, requested)
        .await?;

    Ok(Json(OfflineFeaturesResponse {
        feature_view: view.name.clone(),
        entity_name: view.entity.clone(),
        results,
    }))
}

pub async fn serve(state: AppState, bind_addr: &str) -> FsResult<()> {
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .map_err(|err| FsError::Internal(format!("failed to bind {bind_addr}: {err}")))?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let drainer = state.spawn_outbox_drainer(shutdown_rx);

    let app = build_router(state);
    println!("isogi listening on http://{bind_addr}");
    let serve_result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    let _ = shutdown_tx.send(true);
    let _ = drainer.await;

    serve_result.map_err(|err| FsError::Internal(format!("server error: {err}")))?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    println!("shutdown signal received");
}

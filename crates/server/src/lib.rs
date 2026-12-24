pub mod cache;
pub mod metrics;

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use cache::OnlineCache;
use isogi_core::{
    FeatureConfig, FsError, FsResult, IngestEvent, IngestRequest, IngestResponse,
    OfflineFeaturesRequest, OfflineFeaturesResponse, OnlineBatchRequest, OnlineBatchResponse,
    OnlineFeatureRow, OnlineFeaturesRequest, OnlineFeaturesResponse, parse_duration_ms,
};
use isogi_engine::StreamingEngine;
use isogi_store_offline::OfflineStore;
use isogi_store_online::OnlineStore;
use metrics::Metrics;
use serde_json::json;
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};

const OUTBOX_DRAIN_BATCH: i64 = 1_000;
const OUTBOX_POLL_INTERVAL: Duration = Duration::from_millis(250);
const DEDUP_PRUNE_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<FeatureConfig>,
    pub engine: Arc<Mutex<StreamingEngine>>,
    pub online: OnlineStore,
    pub offline: OfflineStore,
    /// Serializes engine mutation + Postgres commit + rollback so a failed DB commit
    /// can cleanly revert touched entities without racing another concurrent batch.
    ingest_lock: Arc<AsyncMutex<()>>,
    /// Serializes draining so only one worker flushes `offline_outbox` into the offline store at a time.
    drain_lock: Arc<AsyncMutex<()>>,
    outbox_notify: Arc<Notify>,
    read_cache: Option<Arc<OnlineCache>>,
    metrics: Arc<Metrics>,
    dedup_retention: Option<Duration>,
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
        let mut restored_entities = 0usize;
        for view in &config.feature_views {
            let checkpoints = online.load_checkpoints(&view.name).await?;
            restored_entities += checkpoints.len();
            engine.restore_checkpoints(checkpoints)?;
        }

        let dedup_retention = match std::env::var("DEDUP_RETENTION") {
            Ok(raw) if !raw.trim().is_empty() => {
                let ms = parse_duration_ms(&raw)?;
                Some(Duration::from_millis(ms as u64))
            }
            _ => None,
        };

        tracing::info!(
            project = %config.project,
            feature_views = config.feature_views.len(),
            offline_store = offline.backend_name(),
            restored_entities,
            read_cache = read_cache_max_entries.is_some(),
            dedup_retention_secs = dedup_retention.map(|d| d.as_secs()),
            "isogi state initialized"
        );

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
            metrics: Arc::new(Metrics::default()),
            dedup_retention,
        })
    }

    /// Drains all currently pending `offline_outbox` rows from Postgres into the offline store.
    /// Safe to retry after a crash: DuckDB deduplicates by `outbox_id` and ClickHouse uses `ReplacingMergeTree`.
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
            self.metrics
                .outbox_drained_rows_total
                .fetch_add(count as u64, Ordering::Relaxed);
            total_drained += count;

            if (count as i64) < OUTBOX_DRAIN_BATCH {
                break;
            }
        }

        if total_drained > 0 {
            tracing::debug!(
                drained = total_drained,
                offline_store = self.offline.backend_name(),
                "drained offline outbox batch"
            );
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
                state
                    .metrics
                    .outbox_drain_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                tracing::error!(error = %err, "outbox startup drain error");
            }

            let mut tick = tokio::time::interval(OUTBOX_POLL_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut prune_tick = tokio::time::interval(DEDUP_PRUNE_INTERVAL);
            prune_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    _ = state.outbox_notify.notified() => {}
                    _ = tick.tick() => {}
                    _ = prune_tick.tick(), if state.dedup_retention.is_some() => {
                        if let Some(retention) = state.dedup_retention {
                            match state.online.prune_dedup_older_than_secs(retention.as_secs_f64()).await {
                                Ok(pruned) if pruned > 0 => {
                                    state.metrics.dedup_pruned_total.fetch_add(pruned, Ordering::Relaxed);
                                    tracing::debug!(pruned, "pruned expired ingest_dedup rows");
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    tracing::warn!(error = %err, "ingest_dedup prune failed");
                                }
                            }
                        }
                        continue;
                    }
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }

                if let Err(err) = state.drain_outbox_once().await {
                    state
                        .metrics
                        .outbox_drain_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::error!(error = %err, "outbox drain error");
                }
            }

            // Final best-effort flush before shutdown completes.
            if let Err(err) = state.drain_outbox_once().await {
                state
                    .metrics
                    .outbox_drain_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                tracing::error!(error = %err, "outbox shutdown flush error");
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
        .route("/metrics", get(prometheus_metrics))
        .route("/v1/ingest", post(ingest))
        .route("/v1/features/online", post(get_online_features))
        .route("/v1/features/online/batch", post(get_online_features_batch))
        .route("/v1/features/offline", post(get_offline_features))
        .with_state(state)
}

async fn prometheus_metrics(State(state): State<AppState>) -> impl IntoResponse {
    let outbox_pending = state.online.pending_outbox_count().await.ok();
    let cache_stats = state.read_cache.as_ref().map(|c| c.stats());
    let body = state.metrics.render_prometheus(outbox_pending, cache_stats);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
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
    let started = Instant::now();
    state
        .metrics
        .ingest_requests_total
        .fetch_add(1, Ordering::Relaxed);

    if req.events.is_empty() {
        state
            .metrics
            .ingest_duration_seconds
            .observe(started.elapsed());
        return Ok(Json(IngestResponse {
            accepted: 0,
            dropped_late: 0,
            deduped: 0,
            updated_entities: 0,
            offline_rows_queued: 0,
        }));
    }

    let result = ingest_inner(&state, &req.events).await;
    state
        .metrics
        .ingest_duration_seconds
        .observe(started.elapsed());

    match result {
        Ok(resp) => {
            state
                .metrics
                .ingest_events_accepted_total
                .fetch_add(resp.accepted as u64, Ordering::Relaxed);
            state
                .metrics
                .ingest_events_dropped_late_total
                .fetch_add(resp.dropped_late as u64, Ordering::Relaxed);
            state
                .metrics
                .ingest_events_deduped_total
                .fetch_add(resp.deduped as u64, Ordering::Relaxed);
            tracing::debug!(
                accepted = resp.accepted,
                dropped_late = resp.dropped_late,
                deduped = resp.deduped,
                updated_entities = resp.updated_entities,
                offline_rows_queued = resp.offline_rows_queued,
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                "ingested event batch"
            );
            Ok(Json(resp))
        }
        Err(err) => {
            state
                .metrics
                .ingest_errors_total
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(error = %err.0, "ingest request failed");
            Err(err)
        }
    }
}

async fn ingest_inner(
    state: &AppState,
    events: &[IngestEvent],
) -> Result<IngestResponse, ApiError> {
    let _ingest_guard = state.ingest_lock.lock().await;

    // Fast path: check whether any event carries an `event_id`.
    let has_event_ids = events.iter().any(|e| e.event_id.is_some());
    let mut deduped = 0usize;
    let mut owned_filtered: Option<Vec<IngestEvent>> = None;
    let mut dedup_keys: Vec<(String, String, i64)> = Vec::new();

    if has_event_ids {
        // Validate non-empty event_ids and resolve view names without holding the mutex across await.
        let mut candidate_keys: Vec<(String, String)> = Vec::new();
        let mut resolved_views: Vec<Option<(String, String, i64)>> =
            Vec::with_capacity(events.len());
        {
            let engine = state
                .engine
                .lock()
                .map_err(|_| FsError::Internal("engine mutex poisoned".into()))?;
            for ev in events {
                if let Some(eid) = &ev.event_id {
                    if eid.trim().is_empty() {
                        return Err(ApiError(FsError::Validation(
                            "event event_id must not be empty when provided".into(),
                        )));
                    }
                    let view_name = engine
                        .resolve_view_name(ev.feature_view.as_deref())?
                        .to_string();
                    candidate_keys.push((view_name.clone(), eid.clone()));
                    resolved_views.push(Some((view_name, eid.clone(), ev.timestamp)));
                } else {
                    resolved_views.push(None);
                }
            }
        }

        let existing = state.online.existing_event_ids(&candidate_keys).await?;
        let mut seen_in_batch: HashSet<(String, String)> =
            HashSet::with_capacity(candidate_keys.len());
        let mut kept = Vec::with_capacity(events.len());

        for (ev, meta) in events.iter().zip(resolved_views) {
            if let Some((view_name, eid, ts)) = meta {
                let pair = (view_name, eid);
                if existing.contains(&pair) || !seen_in_batch.insert(pair.clone()) {
                    deduped += 1;
                    continue;
                }
                dedup_keys.push((pair.0, pair.1, ts));
            }
            kept.push(ev.clone());
        }

        if kept.is_empty() {
            return Ok(IngestResponse {
                accepted: 0,
                dropped_late: 0,
                deduped,
                updated_entities: 0,
                offline_rows_queued: 0,
            });
        }
        owned_filtered = Some(kept);
    }

    let active_events: &[IngestEvent] = owned_filtered.as_deref().unwrap_or(events);

    let (batch_result, rollback) = {
        let mut engine = state
            .engine
            .lock()
            .map_err(|_| FsError::Internal("engine mutex poisoned".into()))?;
        engine.apply_batch_with_rollback(active_events)?
    };

    // Single Postgres transaction commits online features, tile checkpoints, outbox rows,
    // and event_id dedup markers. If it fails, roll back the in-memory engine so retries never double-count.
    let (batch_result, offline_rows_queued) = match state
        .online
        .commit_ingest_batch_with_dedup(
            &batch_result.online_updates,
            &batch_result.checkpoints,
            &batch_result.offline_updates,
            &dedup_keys,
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
    };

    if offline_rows_queued > 0 {
        state.outbox_notify.notify_one();
    }

    Ok(IngestResponse {
        accepted: batch_result.accepted,
        dropped_late: batch_result.dropped_late,
        deduped,
        updated_entities: batch_result.online_updates.len(),
        offline_rows_queued,
    })
}

fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn resolve_ttl_ms(
    view_ttl_ms: Option<i64>,
    request_max_age: Option<&str>,
) -> FsResult<Option<i64>> {
    match request_max_age {
        Some(raw) => Ok(Some(parse_duration_ms(raw)?)),
        None => Ok(view_ttl_ms),
    }
}

fn apply_online_freshness(
    row: &mut OnlineFeatureRow,
    ttl_ms: Option<i64>,
    null_if_stale: bool,
    now_ms: i64,
    metrics: &Metrics,
) {
    let Some(ttl) = ttl_ms else {
        return;
    };
    let Some(event_ts) = row.event_ts_ms else {
        return;
    };
    let age = (now_ms - event_ts).max(0);
    let is_stale = age > ttl;
    row.age_ms = Some(age);
    row.stale = Some(is_stale);
    if is_stale {
        metrics.online_stale_total.fetch_add(1, Ordering::Relaxed);
        if null_if_stale {
            for val in row.features.values_mut() {
                *val = None;
            }
        }
    }
}

async fn get_online_features(
    State(state): State<AppState>,
    Json(req): Json<OnlineFeaturesRequest>,
) -> Result<Json<OnlineFeaturesResponse>, ApiError> {
    let started = Instant::now();
    state
        .metrics
        .online_requests_total
        .fetch_add(1, Ordering::Relaxed);
    state
        .metrics
        .online_keys_total
        .fetch_add(req.entity_keys.len() as u64, Ordering::Relaxed);

    let view = state
        .config
        .feature_view(&req.feature_view)
        .ok_or_else(|| FsError::NotFound(format!("unknown feature_view '{}'", req.feature_view)))?;
    let requested = view.resolve_features(req.features.as_deref())?;
    let ttl_ms = resolve_ttl_ms(view.ttl_ms()?, req.max_age.as_deref())?;

    let mut results = if let Some(cache) = &state.read_cache {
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

        results.into_iter().flatten().collect::<Vec<_>>()
    } else {
        state
            .online
            .get_online_features(&view.name, &req.entity_keys, &requested)
            .await?
    };

    if ttl_ms.is_some() {
        let now_ms = now_epoch_ms();
        for row in &mut results {
            apply_online_freshness(row, ttl_ms, req.null_if_stale, now_ms, &state.metrics);
        }
    }

    state
        .metrics
        .online_duration_seconds
        .observe(started.elapsed());

    Ok(Json(OnlineFeaturesResponse {
        feature_view: view.name.clone(),
        entity_name: view.entity.clone(),
        results,
    }))
}

async fn get_online_features_batch(
    State(state): State<AppState>,
    Json(req): Json<OnlineBatchRequest>,
) -> Result<Json<OnlineBatchResponse>, ApiError> {
    let started = Instant::now();
    state
        .metrics
        .online_requests_total
        .fetch_add(1, Ordering::Relaxed);
    state.metrics.online_keys_total.fetch_add(
        (req.entity_keys.len() * req.views.len()) as u64,
        Ordering::Relaxed,
    );

    if req.views.is_empty() {
        state
            .metrics
            .online_duration_seconds
            .observe(started.elapsed());
        return Ok(Json(OnlineBatchResponse {
            results: Vec::new(),
        }));
    }

    let request_max_age_ms = req.max_age.as_deref().map(parse_duration_ms).transpose()?;

    struct ViewPlan {
        name: String,
        entity_name: String,
        requested: Vec<String>,
        all_features: Vec<String>,
        ttl_ms: Option<i64>,
        rows: Vec<Option<OnlineFeatureRow>>,
    }

    let mut plans = Vec::with_capacity(req.views.len());
    let mut miss_views = HashSet::new();
    let mut miss_keys = HashSet::new();

    for vreq in &req.views {
        let view = state
            .config
            .feature_view(&vreq.feature_view)
            .ok_or_else(|| {
                FsError::NotFound(format!("unknown feature_view '{}'", vreq.feature_view))
            })?;
        let requested = view.resolve_features(vreq.features.as_deref())?;
        let all_features: Vec<String> = view.features.iter().map(|f| f.name.clone()).collect();
        let ttl_ms = request_max_age_ms.or(view.ttl_ms()?);

        let mut rows = Vec::with_capacity(req.entity_keys.len());
        for key in &req.entity_keys {
            if let Some(cache) = &state.read_cache
                && let Some(hit) = cache.get(&view.name, key, &requested)
            {
                rows.push(Some(hit));
                continue;
            }
            rows.push(None);
            miss_views.insert(view.name.clone());
            miss_keys.insert(key.clone());
        }

        plans.push(ViewPlan {
            name: view.name.clone(),
            entity_name: view.entity.clone(),
            requested,
            all_features,
            ttl_ms,
            rows,
        });
    }

    // Single Postgres round-trip across ALL missing (feature_view, entity_key) pairs.
    let fetched = if !miss_views.is_empty() && !miss_keys.is_empty() {
        let fv_list: Vec<String> = miss_views.into_iter().collect();
        let ek_list: Vec<String> = miss_keys.into_iter().collect();
        state
            .online
            .get_online_features_batch(&fv_list, &ek_list)
            .await?
    } else {
        std::collections::HashMap::new()
    };

    let now_ms = now_epoch_ms();
    let mut out = Vec::with_capacity(plans.len());
    for plan in plans {
        let mut results = Vec::with_capacity(req.entity_keys.len());
        for (key, slot) in req.entity_keys.iter().zip(plan.rows) {
            let mut row = match slot {
                Some(hit) => hit,
                None => match fetched.get(&(plan.name.clone(), key.clone())) {
                    Some((ts, stored)) => {
                        if let Some(cache) = &state.read_cache {
                            let mut full = BTreeMap::new();
                            for name in &plan.all_features {
                                full.insert(name.clone(), stored.get(name).copied().flatten());
                            }
                            cache.put_if_newer(&plan.name, key, *ts, full);
                        }
                        let mut projected = BTreeMap::new();
                        for name in &plan.requested {
                            projected.insert(name.clone(), stored.get(name).copied().flatten());
                        }
                        OnlineFeatureRow {
                            entity_key: key.clone(),
                            event_ts_ms: Some(*ts),
                            features: projected,
                            stale: None,
                            age_ms: None,
                        }
                    }
                    None => {
                        let mut empty = BTreeMap::new();
                        for name in &plan.requested {
                            empty.insert(name.clone(), None);
                        }
                        OnlineFeatureRow {
                            entity_key: key.clone(),
                            event_ts_ms: None,
                            features: empty,
                            stale: None,
                            age_ms: None,
                        }
                    }
                },
            };
            if plan.ttl_ms.is_some() {
                apply_online_freshness(
                    &mut row,
                    plan.ttl_ms,
                    req.null_if_stale,
                    now_ms,
                    &state.metrics,
                );
            }
            results.push(row);
        }
        out.push(OnlineFeaturesResponse {
            feature_view: plan.name,
            entity_name: plan.entity_name,
            results,
        });
    }

    state
        .metrics
        .online_duration_seconds
        .observe(started.elapsed());

    Ok(Json(OnlineBatchResponse { results: out }))
}

async fn get_offline_features(
    State(state): State<AppState>,
    Json(req): Json<OfflineFeaturesRequest>,
) -> Result<Json<OfflineFeaturesResponse>, ApiError> {
    let started = Instant::now();
    state
        .metrics
        .offline_requests_total
        .fetch_add(1, Ordering::Relaxed);
    state
        .metrics
        .offline_rows_total
        .fetch_add(req.rows.len() as u64, Ordering::Relaxed);

    let view = state
        .config
        .feature_view(&req.feature_view)
        .ok_or_else(|| FsError::NotFound(format!("unknown feature_view '{}'", req.feature_view)))?;
    let requested = view.resolve_features(req.features.as_deref())?;
    let ttl_ms = resolve_ttl_ms(view.ttl_ms()?, req.max_age.as_deref())?;

    let mut results = state
        .offline
        .asof_join(view.name.clone(), req.rows, requested)
        .await?;

    if let Some(ttl) = ttl_ms {
        for row in &mut results {
            if let Some(feat_ts) = row.feature_ts_ms {
                let age = (row.request_ts_ms - feat_ts).max(0);
                let is_stale = age > ttl;
                row.age_ms = Some(age);
                row.stale = Some(is_stale);
                if is_stale {
                    state
                        .metrics
                        .offline_stale_total
                        .fetch_add(1, Ordering::Relaxed);
                    if req.null_if_stale {
                        for val in row.features.values_mut() {
                            *val = None;
                        }
                    }
                }
            }
        }
    }

    state
        .metrics
        .offline_duration_seconds
        .observe(started.elapsed());

    tracing::debug!(
        feature_view = %view.name,
        rows = results.len(),
        elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        "served offline point-in-time join"
    );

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
    tracing::info!(bind_addr = %bind_addr, "isogi HTTP server listening");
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
    tracing::info!("shutdown signal received");
}

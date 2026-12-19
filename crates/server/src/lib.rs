use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use isogi_core::{
    FeatureConfig, FsError, FsResult, IngestRequest, IngestResponse, OfflineFeaturesRequest,
    OfflineFeaturesResponse, OnlineFeaturesRequest, OnlineFeaturesResponse,
};
use isogi_engine::StreamingEngine;
use isogi_store_offline::OfflineStore;
use isogi_store_online::OnlineStore;
use serde_json::json;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<FeatureConfig>,
    pub engine: Arc<Mutex<StreamingEngine>>,
    pub online: OnlineStore,
    pub offline: OfflineStore,
}

impl AppState {
    pub async fn init(
        config: FeatureConfig,
        database_url: &str,
        duckdb_path: Option<&Path>,
    ) -> FsResult<Self> {
        config.validate()?;

        let online = OnlineStore::connect(database_url).await?;
        online.migrate().await?;

        let offline = match duckdb_path {
            Some(path) => OfflineStore::open(path)?,
            None => OfflineStore::open_in_memory()?,
        };

        let mut engine = StreamingEngine::new(&config)?;
        for view in &config.feature_views {
            let checkpoints = online.load_checkpoints(&view.name).await?;
            engine.restore_checkpoints(checkpoints)?;
        }

        Ok(Self {
            config: Arc::new(config),
            engine: Arc::new(Mutex::new(engine)),
            online,
            offline,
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
    let views: Vec<&str> = state
        .config
        .feature_views
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    Ok(Json(json!({
        "status": "ok",
        "project": state.config.project,
        "feature_views": views,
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
            offline_rows_appended: 0,
        }));
    }

    let batch_result = {
        let mut engine = state
            .engine
            .lock()
            .map_err(|_| FsError::Internal("engine mutex poisoned".into()))?;
        engine.apply_batch(&req.events)?
    };

    let updated_entities = batch_result.online_updates.len();

    // Persist online features and rolling-window checkpoints atomically in Postgres.
    state
        .online
        .upsert_with_checkpoints(&batch_result.online_updates, &batch_result.checkpoints)
        .await?;

    // Append per-event historical snapshots into DuckDB via Arrow RecordBatch.
    let offline_rows_appended = state
        .offline
        .append_updates(batch_result.offline_updates)
        .await?;

    Ok(Json(IngestResponse {
        accepted: batch_result.accepted,
        dropped_late: batch_result.dropped_late,
        updated_entities,
        offline_rows_appended,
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

    let results = state
        .online
        .get_online_features(&view.name, &req.entity_keys, &requested)
        .await?;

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
    let app = build_router(state);
    println!("isogi listening on http://{bind_addr}");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|err| FsError::Internal(format!("server error: {err}")))?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    println!("shutdown signal received");
}

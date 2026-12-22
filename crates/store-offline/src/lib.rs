pub mod clickhouse;
pub mod duckdb_store;

use std::path::Path;

use isogi_core::{
    FeatureUpdate, FsError, FsResult, OfflineFeatureRow, OfflineQueryRow, OfflineStoreConfig,
    OutboxRow,
};

pub use clickhouse::ClickHouseStore;
pub use duckdb_store::DuckDbStore;

/// Pluggable offline store supporting embedded DuckDB (default) and ClickHouse over HTTP.
#[derive(Clone)]
pub enum OfflineStore {
    DuckDb(DuckDbStore),
    ClickHouse(ClickHouseStore),
}

impl OfflineStore {
    pub fn open(path: &Path) -> FsResult<Self> {
        Ok(Self::DuckDb(DuckDbStore::open(path)?))
    }

    pub fn open_in_memory() -> FsResult<Self> {
        Ok(Self::DuckDb(DuckDbStore::open_in_memory()?))
    }

    pub fn open_clickhouse(
        url: &str,
        database: &str,
        table: &str,
        user: Option<String>,
        password: Option<String>,
    ) -> FsResult<Self> {
        Ok(Self::ClickHouse(ClickHouseStore::connect(
            url, database, table, user, password,
        )?))
    }

    pub fn from_config(config: &OfflineStoreConfig) -> FsResult<Self> {
        match config {
            OfflineStoreConfig::DuckDb { path } => Self::open(Path::new(path)),
            OfflineStoreConfig::ClickHouse {
                url,
                database,
                table,
                user,
                password,
            } => Self::open_clickhouse(url, database, table, user.clone(), password.clone()),
        }
    }

    pub fn backend_name(&self) -> &'static str {
        match self {
            Self::DuckDb(_) => "duckdb",
            Self::ClickHouse(_) => "clickhouse",
        }
    }

    pub async fn append_outbox_rows(&self, rows: Vec<OutboxRow>) -> FsResult<usize> {
        if rows.is_empty() {
            return Ok(0);
        }
        match self {
            Self::DuckDb(s) => s.append_outbox_rows(rows).await,
            Self::ClickHouse(s) => {
                let store = s.clone();
                tokio::task::spawn_blocking(move || store.append_outbox_rows_sync(&rows))
                    .await
                    .map_err(|err| {
                        FsError::Internal(format!("clickhouse outbox append task failed: {err}"))
                    })?
            }
        }
    }

    pub fn append_outbox_rows_sync(&self, rows: &[OutboxRow]) -> FsResult<usize> {
        match self {
            Self::DuckDb(s) => s.append_outbox_rows_sync(rows),
            Self::ClickHouse(s) => s.append_outbox_rows_sync(rows),
        }
    }

    pub async fn append_updates(&self, updates: Vec<FeatureUpdate>) -> FsResult<usize> {
        match self {
            Self::DuckDb(s) => s.append_updates(updates).await,
            Self::ClickHouse(_) => Err(FsError::Config(
                "direct append_updates without outbox_id is only supported for DuckDB".into(),
            )),
        }
    }

    pub fn append_updates_sync(&self, updates: &[FeatureUpdate]) -> FsResult<usize> {
        match self {
            Self::DuckDb(s) => s.append_updates_sync(updates),
            Self::ClickHouse(_) => Err(FsError::Config(
                "direct append_updates without outbox_id is only supported for DuckDB".into(),
            )),
        }
    }

    pub async fn asof_join(
        &self,
        feature_view: String,
        rows: Vec<OfflineQueryRow>,
        requested_features: Vec<String>,
    ) -> FsResult<Vec<OfflineFeatureRow>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        match self {
            Self::DuckDb(s) => s.asof_join(feature_view, rows, requested_features).await,
            Self::ClickHouse(s) => {
                let store = s.clone();
                tokio::task::spawn_blocking(move || {
                    store.asof_join_sync(&feature_view, &rows, &requested_features)
                })
                .await
                .map_err(|err| {
                    FsError::Internal(format!("clickhouse asof_join task failed: {err}"))
                })?
            }
        }
    }

    pub fn asof_join_sync(
        &self,
        feature_view: &str,
        rows: &[OfflineQueryRow],
        requested_features: &[String],
    ) -> FsResult<Vec<OfflineFeatureRow>> {
        match self {
            Self::DuckDb(s) => s.asof_join_sync(feature_view, rows, requested_features),
            Self::ClickHouse(s) => s.asof_join_sync(feature_view, rows, requested_features),
        }
    }

    pub fn export_parquet(
        &self,
        output_path: &Path,
        feature_view: Option<&str>,
    ) -> FsResult<usize> {
        match self {
            Self::DuckDb(s) => s.export_parquet(output_path, feature_view),
            Self::ClickHouse(s) => s.export_parquet(output_path, feature_view),
        }
    }

    pub fn row_count(&self, feature_view: &str) -> FsResult<usize> {
        match self {
            Self::DuckDb(s) => s.row_count(feature_view),
            Self::ClickHouse(s) => s.row_count(feature_view),
        }
    }
}

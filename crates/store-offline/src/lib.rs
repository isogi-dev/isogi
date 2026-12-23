pub mod clickhouse;
pub mod duckdb_store;

use std::path::Path;

use isogi_core::{
    FeatureUpdate, FsError, FsResult, OfflineFeatureRow, OfflineQueryRow, OfflineStoreConfig,
    OutboxRow,
};

pub use clickhouse::ClickHouseStore;
pub use duckdb_store::{DuckDbStore, JoinStats};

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

    /// Runs a point-in-time `ASOF LEFT JOIN` for a Parquet/CSV label dataset against either
    /// DuckDB (native columnar SQL) or ClickHouse (batched HTTP ASOF JOIN stitched via DuckDB).
    pub fn join_dataset_file(
        &self,
        input_path: &Path,
        output_path: &Path,
        feature_view: &str,
        entity_col: &str,
        timestamp_col: &str,
        requested_features: &[String],
    ) -> FsResult<JoinStats> {
        match self {
            Self::DuckDb(s) => s.join_dataset_file(
                input_path,
                output_path,
                feature_view,
                entity_col,
                timestamp_col,
                requested_features,
            ),
            Self::ClickHouse(s) => join_clickhouse_dataset_file(
                s,
                input_path,
                output_path,
                feature_view,
                entity_col,
                timestamp_col,
                requested_features,
            ),
        }
    }
}

fn join_clickhouse_dataset_file(
    store: &ClickHouseStore,
    input_path: &Path,
    output_path: &Path,
    feature_view: &str,
    entity_col: &str,
    timestamp_col: &str,
    requested_features: &[String],
) -> FsResult<JoinStats> {
    use duckdb::{Connection, params};
    use duckdb_store::{
        dataset_write_options, ensure_parent_dir, escape_sql_str, load_labels_temp_table,
        quote_ident,
    };

    const CH_BATCH_SIZE: usize = 10_000;

    let write_opts = dataset_write_options(output_path)?;
    ensure_parent_dir(output_path)?;

    let conn = Connection::open_in_memory()
        .map_err(|err| FsError::Internal(format!("failed to open in-memory DuckDB: {err}")))?;
    let (label_cols, ts_expr) =
        load_labels_temp_table(&conn, input_path, entity_col, timestamp_col)?;

    let entity_q = quote_ident(entity_col);
    let mut stmt = conn
        .prepare(&format!(
            "SELECT l._isogi_row_id, CAST(l.{entity_q} AS VARCHAR), {ts_expr}
             FROM _isogi_labels l
             ORDER BY l._isogi_row_id"
        ))
        .map_err(|err| FsError::Internal(format!("failed to prepare label scan: {err}")))?;
    let rows_iter = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<i64>>(2)?,
            ))
        })
        .map_err(|err| FsError::Internal(format!("failed to scan label rows: {err}")))?;

    let mut row_ids = Vec::new();
    let mut query_rows = Vec::new();
    for item in rows_iter {
        let (rid, ek, ts) =
            item.map_err(|err| FsError::Internal(format!("label scan row error: {err}")))?;
        let Some(ek) = ek else {
            return Err(FsError::Validation(format!(
                "null entity value in column '{entity_col}' at row {rid}"
            )));
        };
        let Some(ts) = ts else {
            return Err(FsError::Validation(format!(
                "null/unparseable timestamp in column '{timestamp_col}' at row {rid}"
            )));
        };
        row_ids.push(rid);
        query_rows.push(OfflineQueryRow {
            entity_key: ek,
            timestamp: ts,
        });
    }
    drop(stmt);

    let mut joined_rows = Vec::with_capacity(query_rows.len());
    for chunk in query_rows.chunks(CH_BATCH_SIZE) {
        let batch = store.asof_join_sync(feature_view, chunk, requested_features)?;
        joined_rows.extend(batch);
    }

    let features: Vec<String> = if requested_features.is_empty() {
        let mut keys = std::collections::BTreeSet::new();
        for row in &joined_rows {
            for k in row.features.keys() {
                keys.insert(k.clone());
            }
        }
        keys.into_iter().collect()
    } else {
        requested_features.to_vec()
    };

    for f in &features {
        if label_cols.iter().any(|c| c == f) {
            return Err(FsError::Validation(format!(
                "feature column '{f}' collides with an existing column in {}",
                input_path.display()
            )));
        }
    }

    conn.execute_batch(
        "CREATE TEMP TABLE _isogi_joined_features (
             _isogi_row_id BIGINT NOT NULL,
             feature_ts_ms BIGINT,
             features_json VARCHAR
         );",
    )
    .map_err(|err| FsError::Internal(format!("failed to create joined temp table: {err}")))?;

    let mut matched_rows = 0usize;
    {
        let mut appender = conn
            .appender("_isogi_joined_features")
            .map_err(|err| FsError::Internal(format!("failed to open DuckDB appender: {err}")))?;
        for (rid, row) in row_ids.iter().zip(&joined_rows) {
            if row.feature_ts_ms.is_some() {
                matched_rows += 1;
            }
            let json_str = serde_json::to_string(&row.features).map_err(|err| {
                FsError::Internal(format!("failed to serialize joined features: {err}"))
            })?;
            appender
                .append_row(params![*rid, row.feature_ts_ms, json_str])
                .map_err(|err| {
                    FsError::Internal(format!("failed to append joined row {rid}: {err}"))
                })?;
        }
        appender
            .flush()
            .map_err(|err| FsError::Internal(format!("failed to flush joined rows: {err}")))?;
    }

    let label_select = label_cols
        .iter()
        .map(|c| format!("l.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let mut feature_selects = vec!["j.feature_ts_ms AS feature_ts_ms".to_string()];
    for f in &features {
        let f_escaped = escape_sql_str(f).replace('"', "\\\"");
        feature_selects.push(format!(
            "json_extract(j.features_json, '$.\"{f_escaped}\"')::DOUBLE AS {}",
            quote_ident(f)
        ));
    }

    let out_escaped = escape_sql_str(&output_path.to_string_lossy());
    conn.execute_batch(&format!(
        "COPY (
             SELECT {label_select}, {}
             FROM _isogi_labels l
             LEFT JOIN _isogi_joined_features j ON l._isogi_row_id = j._isogi_row_id
             ORDER BY l._isogi_row_id
         ) TO '{out_escaped}' ({write_opts});",
        feature_selects.join(", ")
    ))
    .map_err(|err| FsError::Internal(format!("failed to write joined dataset: {err}")))?;

    Ok(JoinStats {
        input_rows: row_ids.len(),
        matched_rows,
        features,
    })
}

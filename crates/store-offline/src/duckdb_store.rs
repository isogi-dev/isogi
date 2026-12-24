use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use duckdb::{Connection, params};
use isogi_core::{FeatureUpdate, FsError, FsResult, OfflineFeatureRow, OfflineQueryRow, OutboxRow};
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct JoinStats {
    pub input_rows: usize,
    pub matched_rows: usize,
    pub features: Vec<String>,
}

#[derive(Clone)]
pub struct DuckDbStore {
    conn: Arc<Mutex<Connection>>,
}

impl DuckDbStore {
    pub fn open(path: &Path) -> FsResult<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|err| {
                FsError::Internal(format!(
                    "failed to create DuckDB parent dir {}: {err}",
                    parent.display()
                ))
            })?;
        }
        let conn = Connection::open(path).map_err(|err| {
            FsError::Internal(format!(
                "failed to open DuckDB at {}: {err}",
                path.display()
            ))
        })?;
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> FsResult<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|err| FsError::Internal(format!("failed to open in-memory DuckDB: {err}")))?;
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> FsResult<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS offline_feature_history (
                outbox_id     BIGINT,
                feature_view  VARCHAR NOT NULL,
                entity_name   VARCHAR NOT NULL,
                entity_key    VARCHAR NOT NULL,
                event_ts_ms   BIGINT NOT NULL,
                features_json VARCHAR NOT NULL
            );
            ALTER TABLE offline_feature_history ADD COLUMN IF NOT EXISTS outbox_id BIGINT;
            "#,
        )
        .map_err(|err| FsError::Internal(format!("failed to init DuckDB schema: {err}")))?;
        Ok(())
    }

    pub async fn append_outbox_rows(&self, rows: Vec<OutboxRow>) -> FsResult<usize> {
        if rows.is_empty() {
            return Ok(0);
        }
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.append_outbox_rows_sync(&rows))
            .await
            .map_err(|err| FsError::Internal(format!("duckdb outbox append task failed: {err}")))?
    }

    /// Idempotently appends outbox rows into DuckDB, skipping any `outbox_id`
    /// already present so replays after a crash never duplicate history rows.
    pub fn append_outbox_rows_sync(&self, rows: &[OutboxRow]) -> FsResult<usize> {
        if rows.is_empty() {
            return Ok(0);
        }

        let outbox_ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
        let feature_views: Vec<&str> = rows
            .iter()
            .map(|r| r.update.feature_view.as_str())
            .collect();
        let entity_names: Vec<&str> = rows.iter().map(|r| r.update.entity_name.as_str()).collect();
        let entity_keys: Vec<&str> = rows.iter().map(|r| r.update.entity_key.as_str()).collect();
        let event_ts: Vec<i64> = rows.iter().map(|r| r.update.event_ts_ms).collect();
        let mut features_json = Vec::with_capacity(rows.len());
        for r in rows {
            features_json.push(serde_json::to_string(&r.update.features).map_err(|err| {
                FsError::Internal(format!("failed to serialize offline features JSON: {err}"))
            })?);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("outbox_id", DataType::Int64, false),
            Field::new("feature_view", DataType::Utf8, false),
            Field::new("entity_name", DataType::Utf8, false),
            Field::new("entity_key", DataType::Utf8, false),
            Field::new("event_ts_ms", DataType::Int64, false),
            Field::new("features_json", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(outbox_ids)),
                Arc::new(StringArray::from(feature_views)),
                Arc::new(StringArray::from(entity_names)),
                Arc::new(StringArray::from(entity_keys)),
                Arc::new(Int64Array::from(event_ts)),
                Arc::new(StringArray::from(features_json)),
            ],
        )
        .map_err(|err| FsError::Internal(format!("failed to build Arrow RecordBatch: {err}")))?;

        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;

        conn.execute_batch(
            r#"
            CREATE OR REPLACE TEMP TABLE _isogi_outbox_staging (
                outbox_id     BIGINT NOT NULL,
                feature_view  VARCHAR NOT NULL,
                entity_name   VARCHAR NOT NULL,
                entity_key    VARCHAR NOT NULL,
                event_ts_ms   BIGINT NOT NULL,
                features_json VARCHAR NOT NULL
            );
            "#,
        )
        .map_err(|err| {
            FsError::Internal(format!("failed to create outbox staging table: {err}"))
        })?;

        {
            let mut appender = conn.appender("_isogi_outbox_staging").map_err(|err| {
                FsError::Internal(format!("failed to open outbox staging appender: {err}"))
            })?;
            appender.append_record_batch(batch).map_err(|err| {
                FsError::Internal(format!("failed to append outbox Arrow batch: {err}"))
            })?;
            appender.flush().map_err(|err| {
                FsError::Internal(format!("failed to flush outbox staging appender: {err}"))
            })?;
        }

        let inserted = conn
            .execute(
                r#"
                INSERT INTO offline_feature_history (
                    outbox_id, feature_view, entity_name, entity_key, event_ts_ms, features_json
                )
                SELECT s.outbox_id, s.feature_view, s.entity_name, s.entity_key, s.event_ts_ms, s.features_json
                FROM (
                    SELECT * FROM _isogi_outbox_staging
                    QUALIFY row_number() OVER (PARTITION BY outbox_id ORDER BY outbox_id) = 1
                ) s
                WHERE NOT EXISTS (
                    SELECT 1 FROM offline_feature_history h
                    WHERE h.outbox_id = s.outbox_id
                )
                ORDER BY s.outbox_id
                "#,
                [],
            )
            .map_err(|err| FsError::Internal(format!("failed to dedup-insert outbox rows: {err}")))?;

        Ok(inserted)
    }

    pub async fn append_updates(&self, updates: Vec<FeatureUpdate>) -> FsResult<usize> {
        if updates.is_empty() {
            return Ok(0);
        }
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.append_updates_sync(&updates))
            .await
            .map_err(|err| FsError::Internal(format!("duckdb append task failed: {err}")))?
    }

    pub fn append_updates_sync(&self, updates: &[FeatureUpdate]) -> FsResult<usize> {
        if updates.is_empty() {
            return Ok(0);
        }

        let outbox_ids: Vec<Option<i64>> = vec![None; updates.len()];
        let feature_views: Vec<&str> = updates.iter().map(|u| u.feature_view.as_str()).collect();
        let entity_names: Vec<&str> = updates.iter().map(|u| u.entity_name.as_str()).collect();
        let entity_keys: Vec<&str> = updates.iter().map(|u| u.entity_key.as_str()).collect();
        let event_ts: Vec<i64> = updates.iter().map(|u| u.event_ts_ms).collect();
        let mut features_json = Vec::with_capacity(updates.len());
        for u in updates {
            features_json.push(serde_json::to_string(&u.features).map_err(|err| {
                FsError::Internal(format!("failed to serialize offline features JSON: {err}"))
            })?);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("outbox_id", DataType::Int64, true),
            Field::new("feature_view", DataType::Utf8, false),
            Field::new("entity_name", DataType::Utf8, false),
            Field::new("entity_key", DataType::Utf8, false),
            Field::new("event_ts_ms", DataType::Int64, false),
            Field::new("features_json", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(outbox_ids)),
                Arc::new(StringArray::from(feature_views)),
                Arc::new(StringArray::from(entity_names)),
                Arc::new(StringArray::from(entity_keys)),
                Arc::new(Int64Array::from(event_ts)),
                Arc::new(StringArray::from(features_json)),
            ],
        )
        .map_err(|err| FsError::Internal(format!("failed to build Arrow RecordBatch: {err}")))?;

        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;
        let mut appender = conn
            .appender("offline_feature_history")
            .map_err(|err| FsError::Internal(format!("failed to open DuckDB appender: {err}")))?;
        appender
            .append_record_batch(batch)
            .map_err(|err| FsError::Internal(format!("failed to append Arrow batch: {err}")))?;
        appender
            .flush()
            .map_err(|err| FsError::Internal(format!("failed to flush DuckDB appender: {err}")))?;

        Ok(updates.len())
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
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            store.asof_join_sync(&feature_view, &rows, &requested_features)
        })
        .await
        .map_err(|err| FsError::Internal(format!("duckdb asof_join task failed: {err}")))?
    }

    pub fn asof_join_sync(
        &self,
        feature_view: &str,
        rows: &[OfflineQueryRow],
        requested_features: &[String],
    ) -> FsResult<Vec<OfflineFeatureRow>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }

        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;

        conn.execute_batch(
            r#"
            CREATE OR REPLACE TEMP TABLE _isogi_asof_query (
                row_idx       BIGINT NOT NULL,
                entity_key    VARCHAR NOT NULL,
                request_ts_ms BIGINT NOT NULL
            );
            "#,
        )
        .map_err(|err| FsError::Internal(format!("failed to create temp query table: {err}")))?;

        {
            let row_idxs: Vec<i64> = (0..rows.len() as i64).collect();
            let entity_keys: Vec<&str> = rows.iter().map(|r| r.entity_key.as_str()).collect();
            let request_ts: Vec<i64> = rows.iter().map(|r| r.timestamp).collect();

            let q_schema = Arc::new(Schema::new(vec![
                Field::new("row_idx", DataType::Int64, false),
                Field::new("entity_key", DataType::Utf8, false),
                Field::new("request_ts_ms", DataType::Int64, false),
            ]));
            let q_batch = RecordBatch::try_new(
                q_schema,
                vec![
                    Arc::new(Int64Array::from(row_idxs)),
                    Arc::new(StringArray::from(entity_keys)),
                    Arc::new(Int64Array::from(request_ts)),
                ],
            )
            .map_err(|err| {
                FsError::Internal(format!("failed to build query Arrow RecordBatch: {err}"))
            })?;

            let mut appender = conn.appender("_isogi_asof_query").map_err(|err| {
                FsError::Internal(format!("failed to open temp query appender: {err}"))
            })?;
            appender.append_record_batch(q_batch).map_err(|err| {
                FsError::Internal(format!("failed to append query Arrow batch: {err}"))
            })?;
            appender
                .flush()
                .map_err(|err| FsError::Internal(format!("failed to flush temp query: {err}")))?;
        }

        let mut stmt = conn
            .prepare(
                r#"
                SELECT q.entity_key, q.request_ts_ms, h.event_ts_ms, h.features_json
                FROM (
                    SELECT row_idx, entity_key, request_ts_ms
                    FROM _isogi_asof_query
                    ORDER BY entity_key, request_ts_ms
                ) q
                ASOF LEFT JOIN (
                    SELECT entity_key, event_ts_ms, features_json
                    FROM offline_feature_history
                    WHERE feature_view = ?
                    QUALIFY row_number() OVER (
                        PARTITION BY entity_key, event_ts_ms
                        ORDER BY rowid DESC
                    ) = 1
                    ORDER BY entity_key, event_ts_ms
                ) h
                  ON q.entity_key = h.entity_key
                 AND q.request_ts_ms >= h.event_ts_ms
                ORDER BY q.row_idx
                "#,
            )
            .map_err(|err| {
                FsError::Internal(format!("failed to prepare ASOF JOIN query: {err}"))
            })?;

        let mapped = stmt
            .query_map(params![feature_view], |row| {
                let entity_key: String = row.get(0)?;
                let request_ts_ms: i64 = row.get(1)?;
                let feature_ts_ms: Option<i64> = row.get(2)?;
                let features_json: Option<String> = row.get(3)?;
                Ok((entity_key, request_ts_ms, feature_ts_ms, features_json))
            })
            .map_err(|err| FsError::Internal(format!("ASOF JOIN execution failed: {err}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for item in mapped {
            let (entity_key, request_ts_ms, feature_ts_ms, features_json) =
                item.map_err(|err| FsError::Internal(format!("ASOF JOIN row error: {err}")))?;

            let mut features = BTreeMap::new();
            if let Some(json_str) = features_json {
                let parsed: Value = serde_json::from_str(&json_str).map_err(|err| {
                    FsError::Internal(format!("invalid features_json in offline store: {err}"))
                })?;
                let obj = parsed.as_object();
                for name in requested_features {
                    let v = obj.and_then(|m| m.get(name)).and_then(|x| x.as_f64());
                    features.insert(name.clone(), v);
                }
            } else {
                for name in requested_features {
                    features.insert(name.clone(), None);
                }
            }

            out.push(OfflineFeatureRow {
                entity_key,
                request_ts_ms,
                feature_ts_ms,
                features,
                stale: None,
                age_ms: None,
            });
        }

        Ok(out)
    }

    pub fn export_parquet(
        &self,
        output_path: &Path,
        feature_view: Option<&str>,
    ) -> FsResult<usize> {
        if let Some(parent) = output_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|err| {
                FsError::Internal(format!(
                    "failed to create parquet parent dir {}: {err}",
                    parent.display()
                ))
            })?;
        }

        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;
        let escaped_path = output_path.to_string_lossy().replace('\'', "''");

        let (count_sql, copy_sql) = match feature_view {
            Some(fv) => {
                let escaped_fv = fv.replace('\'', "''");
                (
                    format!(
                        "SELECT COUNT(*) FROM offline_feature_history WHERE feature_view = '{escaped_fv}'"
                    ),
                    format!(
                        "COPY (SELECT feature_view, entity_name, entity_key, event_ts_ms, features_json FROM offline_feature_history WHERE feature_view = '{escaped_fv}' ORDER BY event_ts_ms) TO '{escaped_path}' (FORMAT PARQUET)"
                    ),
                )
            }
            None => (
                "SELECT COUNT(*) FROM offline_feature_history".to_string(),
                format!(
                    "COPY (SELECT feature_view, entity_name, entity_key, event_ts_ms, features_json FROM offline_feature_history ORDER BY feature_view, event_ts_ms) TO '{escaped_path}' (FORMAT PARQUET)"
                ),
            ),
        };

        let count: i64 = conn
            .query_row(&count_sql, [], |r| r.get(0))
            .map_err(|err| FsError::Internal(format!("failed to count offline rows: {err}")))?;

        conn.execute_batch(&copy_sql)
            .map_err(|err| FsError::Internal(format!("failed to export Parquet: {err}")))?;

        Ok(count as usize)
    }

    pub fn row_count(&self, feature_view: &str) -> FsResult<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM offline_feature_history WHERE feature_view = ?",
                params![feature_view],
                |r| r.get(0),
            )
            .map_err(|err| FsError::Internal(format!("failed to count offline rows: {err}")))?;
        Ok(count as usize)
    }

    /// Joins a Parquet or CSV label dataset against historical features using a native
    /// DuckDB `ASOF LEFT JOIN` and writes the enriched training dataset to Parquet or CSV.
    pub fn join_dataset_file(
        &self,
        input_path: &Path,
        output_path: &Path,
        feature_view: &str,
        entity_col: &str,
        timestamp_col: &str,
        requested_features: &[String],
    ) -> FsResult<JoinStats> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| FsError::Internal("duckdb mutex poisoned".into()))?;
        join_dataset_with_conn(
            &conn,
            input_path,
            output_path,
            feature_view,
            entity_col,
            timestamp_col,
            requested_features,
        )
    }
}

pub(crate) fn dataset_read_expr(path: &Path) -> FsResult<String> {
    let escaped = escape_sql_str(&path.to_string_lossy());
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("parquet") => Ok(format!("read_parquet('{escaped}')")),
        Some("csv") => Ok(format!("read_csv_auto('{escaped}', header=true)")),
        other => Err(FsError::Config(format!(
            "unsupported input format {:?} for {} (expected .parquet or .csv)",
            other,
            path.display()
        ))),
    }
}

pub(crate) fn dataset_write_options(path: &Path) -> FsResult<&'static str> {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("parquet") => Ok("FORMAT PARQUET"),
        Some("csv") => Ok("HEADER, DELIMITER ','"),
        other => Err(FsError::Config(format!(
            "unsupported output format {:?} for {} (expected .parquet or .csv)",
            other,
            path.display()
        ))),
    }
}

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn escape_sql_str(input: &str) -> String {
    input.replace('\'', "''")
}

pub(crate) fn ensure_parent_dir(path: &Path) -> FsResult<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|err| {
            FsError::Internal(format!(
                "failed to create parent dir {}: {err}",
                parent.display()
            ))
        })?;
    }
    Ok(())
}

pub(crate) fn describe_label_columns(
    conn: &Connection,
    table: &str,
) -> FsResult<Vec<(String, String)>> {
    let mut stmt = conn
        .prepare(&format!("DESCRIBE {}", quote_ident(table)))
        .map_err(|err| FsError::Internal(format!("failed to describe {table}: {err}")))?;
    let rows = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(|err| FsError::Internal(format!("failed to read describe rows: {err}")))?;
    let mut cols = Vec::new();
    for item in rows {
        cols.push(item.map_err(|err| FsError::Internal(format!("describe row error: {err}")))?);
    }
    Ok(cols)
}

pub(crate) fn timestamp_to_epoch_ms_expr(col: &str, col_type: &str) -> String {
    let q = quote_ident(col);
    let upper = col_type.to_ascii_uppercase();
    if upper.contains("INT") {
        format!("CAST(l.{q} AS BIGINT)")
    } else if upper.starts_with("TIMESTAMP") || upper == "DATE" {
        format!("epoch_ms(CAST(l.{q} AS TIMESTAMPTZ))")
    } else {
        format!("COALESCE(TRY_CAST(l.{q} AS BIGINT), epoch_ms(TRY_CAST(l.{q} AS TIMESTAMPTZ)))")
    }
}

pub(crate) fn load_labels_temp_table(
    conn: &Connection,
    input_path: &Path,
    entity_col: &str,
    timestamp_col: &str,
) -> FsResult<(Vec<String>, String)> {
    let read_expr = dataset_read_expr(input_path)?;
    conn.execute_batch(&format!(
        "DROP TABLE IF EXISTS _isogi_labels;
         CREATE TEMP TABLE _isogi_labels AS
         SELECT row_number() OVER () AS _isogi_row_id, * FROM {read_expr};"
    ))
    .map_err(|err| {
        FsError::Internal(format!(
            "failed to read input dataset {}: {err}",
            input_path.display()
        ))
    })?;

    let cols = describe_label_columns(conn, "_isogi_labels")?;
    if !cols.iter().any(|(c, _)| c == entity_col) {
        return Err(FsError::Validation(format!(
            "entity column '{entity_col}' not found in {}",
            input_path.display()
        )));
    }
    let Some((_, ts_type)) = cols.iter().find(|(c, _)| c == timestamp_col) else {
        return Err(FsError::Validation(format!(
            "timestamp column '{timestamp_col}' not found in {}",
            input_path.display()
        )));
    };
    let ts_expr = timestamp_to_epoch_ms_expr(timestamp_col, ts_type);
    let col_names = cols
        .into_iter()
        .map(|(c, _)| c)
        .filter(|c| c != "_isogi_row_id")
        .collect();
    Ok((col_names, ts_expr))
}

fn discover_feature_names(conn: &Connection, feature_view: &str) -> FsResult<Vec<String>> {
    let mut stmt = conn
        .prepare(
            "SELECT DISTINCT k FROM (
                 SELECT unnest(json_keys(features_json)) AS k
                 FROM offline_feature_history
                 WHERE feature_view = ?
             ) ORDER BY k",
        )
        .map_err(|err| FsError::Internal(format!("failed to discover feature keys: {err}")))?;
    let mapped = stmt
        .query_map(params![feature_view], |r| r.get::<_, String>(0))
        .map_err(|err| FsError::Internal(format!("failed to query feature keys: {err}")))?;
    let mut names = Vec::new();
    for item in mapped {
        names.push(item.map_err(|err| FsError::Internal(format!("feature key row error: {err}")))?);
    }
    Ok(names)
}

fn join_dataset_with_conn(
    conn: &Connection,
    input_path: &Path,
    output_path: &Path,
    feature_view: &str,
    entity_col: &str,
    timestamp_col: &str,
    requested_features: &[String],
) -> FsResult<JoinStats> {
    let write_opts = dataset_write_options(output_path)?;
    ensure_parent_dir(output_path)?;

    let (label_cols, ts_expr) =
        load_labels_temp_table(conn, input_path, entity_col, timestamp_col)?;

    let features: Vec<String> = if requested_features.is_empty() {
        discover_feature_names(conn, feature_view)?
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

    let fv_escaped = escape_sql_str(feature_view);
    let entity_q = quote_ident(entity_col);
    let label_select = label_cols
        .iter()
        .map(|c| format!("l.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");

    let mut feature_selects = vec!["h.event_ts_ms AS feature_ts_ms".to_string()];
    for f in &features {
        let f_escaped = escape_sql_str(f).replace('"', "\\\"");
        feature_selects.push(format!(
            "json_extract(h.features_json, '$.\"{f_escaped}\"')::DOUBLE AS {}",
            quote_ident(f)
        ));
    }

    let join_sql = format!(
        "SELECT {label_select}, {}
         FROM (
             SELECT *, {ts_expr} AS _isogi_req_ts_ms
             FROM _isogi_labels l
             ORDER BY CAST(l.{entity_q} AS VARCHAR), _isogi_req_ts_ms
         ) l
         ASOF LEFT JOIN (
             SELECT entity_key, event_ts_ms, features_json
             FROM offline_feature_history
             WHERE feature_view = '{fv_escaped}'
             QUALIFY row_number() OVER (
                 PARTITION BY entity_key, event_ts_ms
                 ORDER BY rowid DESC
             ) = 1
             ORDER BY entity_key, event_ts_ms
         ) h
           ON CAST(l.{entity_q} AS VARCHAR) = h.entity_key
          AND l._isogi_req_ts_ms >= h.event_ts_ms
         ORDER BY l._isogi_row_id",
        feature_selects.join(", ")
    );

    let (input_rows, matched_rows): (i64, i64) = conn
        .query_row(
            &format!("SELECT COUNT(*), COUNT(feature_ts_ms) FROM ({join_sql})"),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|err| FsError::Internal(format!("ASOF JOIN count failed: {err}")))?;

    let out_escaped = escape_sql_str(&output_path.to_string_lossy());
    conn.execute_batch(&format!(
        "COPY ({join_sql}) TO '{out_escaped}' ({write_opts});"
    ))
    .map_err(|err| FsError::Internal(format!("failed to write joined dataset: {err}")))?;

    Ok(JoinStats {
        input_rows: input_rows as usize,
        matched_rows: matched_rows as usize,
        features,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(key: &str, ts: i64, count: f64, sum: f64) -> FeatureUpdate {
        let mut features = BTreeMap::new();
        features.insert("txn_count_1h".to_string(), Some(count));
        features.insert("txn_sum_1h".to_string(), Some(sum));
        FeatureUpdate {
            feature_view: "user_transactions_1h".to_string(),
            entity_name: "user_id".to_string(),
            entity_key: key.to_string(),
            event_ts_ms: ts,
            features,
        }
    }

    #[test]
    fn appends_arrow_batches_and_runs_point_in_time_asof_join() {
        let store = DuckDbStore::open_in_memory().unwrap();
        let updates = vec![
            update("u1", 1000, 1.0, 10.0),
            update("u1", 2000, 2.0, 35.0),
            update("u2", 1500, 1.0, 5.0),
        ];
        let appended = store.append_updates_sync(&updates).unwrap();
        assert_eq!(appended, 3);
        assert_eq!(store.row_count("user_transactions_1h").unwrap(), 3);

        let query = vec![
            OfflineQueryRow {
                entity_key: "u1".to_string(),
                timestamp: 1500,
            },
            OfflineQueryRow {
                entity_key: "u1".to_string(),
                timestamp: 2500,
            },
            OfflineQueryRow {
                entity_key: "u1".to_string(),
                timestamp: 500,
            },
        ];
        let res = store
            .asof_join_sync(
                "user_transactions_1h",
                &query,
                &["txn_count_1h".into(), "txn_sum_1h".into()],
            )
            .unwrap();

        assert_eq!(res[0].feature_ts_ms, Some(1000));
        assert_eq!(res[0].features["txn_sum_1h"], Some(10.0));
        assert_eq!(res[1].feature_ts_ms, Some(2000));
        assert_eq!(res[1].features["txn_sum_1h"], Some(35.0));
        assert_eq!(res[2].feature_ts_ms, None);
        assert_eq!(res[2].features["txn_sum_1h"], None);
    }

    #[test]
    fn outbox_append_is_idempotent_on_replay() {
        let store = DuckDbStore::open_in_memory().unwrap();
        let first = vec![
            OutboxRow {
                id: 10,
                update: update("u1", 1000, 1.0, 10.0),
            },
            OutboxRow {
                id: 11,
                update: update("u1", 2000, 2.0, 30.0),
            },
        ];
        assert_eq!(store.append_outbox_rows_sync(&first).unwrap(), 2);

        // Replay overlaps on ids 10 & 11 plus one new id 12.
        let replay = vec![
            OutboxRow {
                id: 10,
                update: update("u1", 1000, 1.0, 10.0),
            },
            OutboxRow {
                id: 11,
                update: update("u1", 2000, 2.0, 30.0),
            },
            OutboxRow {
                id: 12,
                update: update("u1", 3000, 3.0, 60.0),
            },
        ];
        assert_eq!(store.append_outbox_rows_sync(&replay).unwrap(), 1);
        assert_eq!(store.row_count("user_transactions_1h").unwrap(), 3);
    }

    #[test]
    fn joins_csv_and_parquet_label_files_with_asof_semantics() {
        let store = DuckDbStore::open_in_memory().unwrap();
        store
            .append_updates_sync(&[
                update("u1", 1_700_000_000_000, 1.0, 10.0),
                update("u1", 1_700_000_060_000, 2.0, 35.0),
                update("u2", 1_700_000_030_000, 1.0, 99.0),
            ])
            .unwrap();

        let tmp = std::env::temp_dir().join(format!("isogi_join_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let labels_csv = tmp.join("labels.csv");
        fs::write(
            &labels_csv,
            "user_id,label_ts,is_fraud\n\
             u1,2023-11-14T22:13:40Z,0\n\
             u1,2023-11-14T22:14:30Z,1\n\
             u2,2023-11-14T22:13:00Z,0\n",
        )
        .unwrap();

        let out_parquet = tmp.join("train.parquet");
        let stats = store
            .join_dataset_file(
                &labels_csv,
                &out_parquet,
                "user_transactions_1h",
                "user_id",
                "label_ts",
                &[],
            )
            .unwrap();
        assert_eq!(stats.input_rows, 3);
        assert_eq!(stats.matched_rows, 2);
        assert_eq!(stats.features, vec!["txn_count_1h", "txn_sum_1h"]);

        type JoinRow = (String, i64, Option<i64>, Option<f64>, Option<f64>);
        let conn = store.conn.lock().unwrap();
        let rows: Vec<JoinRow> = conn
            .prepare(&format!(
                "SELECT user_id, is_fraud, feature_ts_ms, txn_count_1h, txn_sum_1h FROM read_parquet('{}')",
                escape_sql_str(&out_parquet.to_string_lossy())
            ))
            .unwrap()
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            rows[0],
            (
                "u1".into(),
                0,
                Some(1_700_000_000_000),
                Some(1.0),
                Some(10.0)
            )
        );
        assert_eq!(
            rows[1],
            (
                "u1".into(),
                1,
                Some(1_700_000_060_000),
                Some(2.0),
                Some(35.0)
            )
        );
        assert_eq!(rows[2], ("u2".into(), 0, None, None, None));
        drop(conn);

        // Also test CSV output round-trip.
        let out_csv = tmp.join("train.csv");
        let stats_csv = store.join_dataset_file(
            &out_parquet,
            &out_csv,
            "user_transactions_1h",
            "user_id",
            "label_ts",
            &["txn_sum_1h".to_string()],
        );
        // Should fail cleanly because feature column txn_sum_1h already exists in out_parquet.
        assert!(stats_csv.is_err());

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn join_breaks_same_millisecond_ties_deterministically() {
        let store = DuckDbStore::open_in_memory().unwrap();
        // Two updates at the exact same millisecond: latest row (sum=25.0) must win.
        store
            .append_updates_sync(&[
                update("u1", 1_700_000_000_000, 1.0, 10.0),
                update("u1", 1_700_000_000_000, 2.0, 25.0),
            ])
            .unwrap();

        let tmp = std::env::temp_dir().join(format!("isogi_tie_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        let labels_csv = tmp.join("labels.csv");
        fs::write(&labels_csv, "user_id,label_ts\nu1,1700000000000\n").unwrap();
        let out_parquet = tmp.join("out.parquet");
        let stats = store
            .join_dataset_file(
                &labels_csv,
                &out_parquet,
                "user_transactions_1h",
                "user_id",
                "label_ts",
                &[],
            )
            .unwrap();
        assert_eq!(stats.input_rows, 1);
        assert_eq!(stats.matched_rows, 1);

        let conn = store.conn.lock().unwrap();
        let (cnt, sum): (f64, f64) = conn
            .query_row(
                &format!(
                    "SELECT txn_count_1h, txn_sum_1h FROM read_parquet('{}')",
                    escape_sql_str(&out_parquet.to_string_lossy())
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(cnt, 2.0);
        assert_eq!(sum, 25.0);
        drop(conn);
        let _ = fs::remove_dir_all(&tmp);
    }
}

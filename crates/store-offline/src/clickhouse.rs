use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

use isogi_core::{
    FsError, FsResult, OfflineFeatureRow, OfflineQueryRow, OutboxRow, validate_sql_ident,
};
use serde_json::{Value, json};
use ureq::Agent;

#[derive(Clone)]
pub struct ClickHouseStore {
    agent: Agent,
    base_url: String,
    database: String,
    table: String,
    user: Option<String>,
    password: Option<String>,
}

impl ClickHouseStore {
    pub fn connect(
        url: &str,
        database: &str,
        table: &str,
        user: Option<String>,
        password: Option<String>,
    ) -> FsResult<Self> {
        let base_url = url.trim().trim_end_matches('/').to_string();
        if base_url.is_empty() {
            return Err(FsError::Config("ClickHouse URL must not be empty".into()));
        }
        validate_sql_ident(database, "clickhouse database")?;
        validate_sql_ident(table, "clickhouse table")?;

        let config = Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(30)))
            .build();
        let store = Self {
            agent: config.into(),
            base_url,
            database: database.to_string(),
            table: table.to_string(),
            user: user.filter(|u| !u.is_empty()),
            password: password.filter(|p| !p.is_empty()),
        };
        store.init_schema()?;
        Ok(store)
    }

    fn qualified_table(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }

    fn post_sql(&self, sql: String) -> FsResult<String> {
        let mut req = self
            .agent
            .post(&format!("{}/", self.base_url))
            .header("Content-Type", "text/plain; charset=utf-8");
        if let Some(user) = &self.user {
            req = req.header("X-ClickHouse-User", user);
        }
        if let Some(password) = &self.password {
            req = req.header("X-ClickHouse-Key", password);
        }
        let mut resp = req
            .send(sql)
            .map_err(|err| FsError::Internal(format!("ClickHouse HTTP error: {err}")))?;
        let body = resp
            .body_mut()
            .read_to_string()
            .map_err(|err| FsError::Internal(format!("ClickHouse read body error: {err}")))?;
        Ok(body)
    }

    fn post_sql_bytes(&self, sql: String) -> FsResult<Vec<u8>> {
        let mut req = self
            .agent
            .post(&format!("{}/", self.base_url))
            .header("Content-Type", "text/plain; charset=utf-8");
        if let Some(user) = &self.user {
            req = req.header("X-ClickHouse-User", user);
        }
        if let Some(password) = &self.password {
            req = req.header("X-ClickHouse-Key", password);
        }
        let mut resp = req
            .send(sql)
            .map_err(|err| FsError::Internal(format!("ClickHouse HTTP error: {err}")))?;
        let mut bytes = Vec::new();
        resp.body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|err| FsError::Internal(format!("ClickHouse read bytes error: {err}")))?;
        Ok(bytes)
    }

    fn init_schema(&self) -> FsResult<()> {
        let create_db = format!("CREATE DATABASE IF NOT EXISTS {}", self.database);
        self.post_sql(create_db)?;

        let create_table = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                outbox_id Int64, \
                feature_view String, \
                entity_name String, \
                entity_key String, \
                event_ts_ms Int64, \
                features_json String\
            ) ENGINE = ReplacingMergeTree \
            PARTITION BY feature_view \
            ORDER BY (feature_view, entity_key, event_ts_ms, outbox_id)",
            self.qualified_table()
        );
        self.post_sql(create_table)?;
        Ok(())
    }

    /// Idempotently inserts outbox rows using `JSONEachRow`.
    /// `ReplacingMergeTree` deduplicates identical `(feature_view, entity_key, event_ts_ms, outbox_id)`
    /// keys on merges and immediately on reads using `FINAL`.
    pub fn append_outbox_rows_sync(&self, rows: &[OutboxRow]) -> FsResult<usize> {
        if rows.is_empty() {
            return Ok(0);
        }
        let mut payload = String::with_capacity(rows.len() * 160);
        payload.push_str(&format!(
            "INSERT INTO {} FORMAT JSONEachRow\n",
            self.qualified_table()
        ));
        for row in rows {
            let features_json = serde_json::to_string(&row.update.features).map_err(|err| {
                FsError::Internal(format!("failed to serialize offline features JSON: {err}"))
            })?;
            let line = json!({
                "outbox_id": row.id,
                "feature_view": row.update.feature_view,
                "entity_name": row.update.entity_name,
                "entity_key": row.update.entity_key,
                "event_ts_ms": row.update.event_ts_ms,
                "features_json": features_json,
            });
            payload.push_str(&line.to_string());
            payload.push('\n');
        }
        self.post_sql(payload)?;
        Ok(rows.len())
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

        let mut query_selects = Vec::with_capacity(rows.len());
        for (idx, r) in rows.iter().enumerate() {
            query_selects.push(format!(
                "SELECT {idx} AS row_idx, '{}' AS entity_key, {} AS request_ts_ms",
                escape_ch_string(&r.entity_key),
                r.timestamp
            ));
        }
        let q_cte = query_selects.join(" UNION ALL ");
        let fv_escaped = escape_ch_string(feature_view);

        let sql = format!(
            "SELECT q.entity_key, q.request_ts_ms, h.event_ts_ms, h.features_json \
             FROM ({q_cte}) AS q \
             ASOF LEFT JOIN (\
                SELECT entity_key, event_ts_ms, argMax(features_json, outbox_id) AS features_json \
                FROM {} FINAL \
                WHERE feature_view = '{fv_escaped}' \
                GROUP BY entity_key, event_ts_ms\
             ) AS h \
               ON q.entity_key = h.entity_key \
              AND q.request_ts_ms >= h.event_ts_ms \
             ORDER BY q.row_idx \
             SETTINGS join_use_nulls = 1 \
             FORMAT JSONEachRow",
            self.qualified_table()
        );

        let body = self.post_sql(sql)?;
        let mut out = Vec::with_capacity(rows.len());
        for line in body.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj: Value = serde_json::from_str(trimmed).map_err(|err| {
                FsError::Internal(format!("invalid ClickHouse JSONEachRow response: {err}"))
            })?;
            let entity_key = obj
                .get("entity_key")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let request_ts_ms =
                obj.get("request_ts_ms")
                    .and_then(value_as_i64)
                    .ok_or_else(|| {
                        FsError::Internal("ClickHouse response missing request_ts_ms".into())
                    })?;
            let feature_ts_ms = obj.get("event_ts_ms").and_then(value_as_i64);

            let mut features = BTreeMap::new();
            if let Some(json_str) = obj.get("features_json").and_then(|v| v.as_str()) {
                let parsed: Value = serde_json::from_str(json_str).map_err(|err| {
                    FsError::Internal(format!("invalid features_json in ClickHouse: {err}"))
                })?;
                let fmap = parsed.as_object();
                for name in requested_features {
                    let v = fmap.and_then(|m| m.get(name)).and_then(|x| x.as_f64());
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

    pub fn row_count(&self, feature_view: &str) -> FsResult<usize> {
        let fv_escaped = escape_ch_string(feature_view);
        let sql = format!(
            "SELECT count() AS cnt FROM {} FINAL WHERE feature_view = '{fv_escaped}' FORMAT JSONEachRow",
            self.qualified_table()
        );
        let body = self.post_sql(sql)?;
        let line = body.lines().next().unwrap_or("").trim();
        let val: Value = serde_json::from_str(line).map_err(|err| {
            FsError::Internal(format!("invalid ClickHouse count response: {err}"))
        })?;
        let count = val
            .get("cnt")
            .and_then(value_as_i64)
            .ok_or_else(|| FsError::Internal("ClickHouse count response missing cnt".into()))?;
        Ok(count.max(0) as usize)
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
        let where_clause = match feature_view {
            Some(fv) => format!("WHERE feature_view = '{}'", escape_ch_string(fv)),
            None => String::new(),
        };
        let count_sql = format!(
            "SELECT count() AS cnt FROM {} FINAL {where_clause} FORMAT JSONEachRow",
            self.qualified_table()
        );
        let count_body = self.post_sql(count_sql)?;
        let count_val: Value = serde_json::from_str(count_body.lines().next().unwrap_or("{}"))
            .map_err(|err| {
                FsError::Internal(format!("invalid ClickHouse count response: {err}"))
            })?;
        let count = count_val
            .get("cnt")
            .and_then(value_as_i64)
            .unwrap_or(0)
            .max(0) as usize;

        let copy_sql = format!(
            "SELECT feature_view, entity_name, entity_key, event_ts_ms, features_json \
             FROM {} FINAL {where_clause} ORDER BY feature_view, event_ts_ms FORMAT Parquet",
            self.qualified_table()
        );
        let bytes = self.post_sql_bytes(copy_sql)?;
        fs::write(output_path, &bytes).map_err(|err| {
            FsError::Internal(format!(
                "failed to write parquet file {}: {err}",
                output_path.display()
            ))
        })?;
        Ok(count)
    }
}

fn escape_ch_string(input: &str) -> String {
    input.replace('\\', "\\\\").replace('\'', "\\'")
}

fn value_as_i64(val: &Value) -> Option<i64> {
    if let Some(n) = val.as_i64() {
        return Some(n);
    }
    // ClickHouse often formats Int64/UInt64 as strings in JSON.
    val.as_str().and_then(|s| s.parse::<i64>().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use isogi_core::FeatureUpdate;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    type CapturedRequests = Arc<Mutex<Vec<(String, Option<String>)>>>;

    fn spawn_mock_clickhouse(
        responses: Vec<String>,
    ) -> (String, CapturedRequests, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_clone = captured.clone();

        let handle = thread::spawn(move || {
            for resp_body in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut content_len = 0usize;
                let mut user_hdr: Option<String> = None;

                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        break;
                    }
                    let lower = trimmed.to_ascii_lowercase();
                    if let Some(v) = lower.strip_prefix("content-length:") {
                        content_len = v.trim().parse().unwrap_or(0);
                    } else if lower.starts_with("x-clickhouse-user:") {
                        user_hdr = trimmed.split_once(':').map(|(_, v)| v.trim().to_string());
                    }
                }
                let mut body = vec![0u8; content_len];
                reader.read_exact(&mut body).unwrap();
                let body_str = String::from_utf8(body).unwrap();
                captured_clone.lock().unwrap().push((body_str, user_hdr));

                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                stream.write_all(http_resp.as_bytes()).unwrap();
            }
        });

        (format!("http://{addr}"), captured, handle)
    }

    #[test]
    fn rejects_unsafe_clickhouse_identifiers() {
        let err = ClickHouseStore::connect(
            "http://127.0.0.1:8123",
            "bad; DROP TABLE x",
            "offline_feature_history",
            None,
            None,
        );
        assert!(err.is_err());
    }

    #[test]
    fn sends_ddl_insert_and_asof_join_over_http() {
        let asof_json = concat!(
            r#"{"entity_key":"u1","request_ts_ms":1500,"event_ts_ms":1000,"features_json":"{\"txn_sum_1h\":10.0,\"txn_count_1h\":1.0}"}"#,
            "\n",
            r#"{"entity_key":"u1","request_ts_ms":500,"event_ts_ms":null,"features_json":null}"#,
            "\n"
        )
        .to_string();
        let (url, captured, handle) = spawn_mock_clickhouse(vec![
            String::new(), // CREATE DATABASE
            String::new(), // CREATE TABLE
            String::new(), // INSERT JSONEachRow
            asof_json,     // ASOF LEFT JOIN
            "{\"cnt\":\"2\"}\n".to_string(),
        ]);

        let store = ClickHouseStore::connect(
            &url,
            "isogi",
            "history",
            Some("analyst".to_string()),
            Some("secret".to_string()),
        )
        .unwrap();

        let mut features = BTreeMap::new();
        features.insert("txn_count_1h".to_string(), Some(1.0));
        features.insert("txn_sum_1h".to_string(), Some(10.0));
        let rows = vec![OutboxRow {
            id: 7,
            update: FeatureUpdate {
                feature_view: "user_transactions_1h".to_string(),
                entity_name: "user_id".to_string(),
                entity_key: "u1".to_string(),
                event_ts_ms: 1000,
                features,
            },
        }];
        assert_eq!(store.append_outbox_rows_sync(&rows).unwrap(), 1);

        let query = vec![
            OfflineQueryRow {
                entity_key: "u1".to_string(),
                timestamp: 1500,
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
        assert_eq!(res[1].feature_ts_ms, None);
        assert_eq!(res[1].features["txn_sum_1h"], None);

        assert_eq!(store.row_count("user_transactions_1h").unwrap(), 2);

        handle.join().unwrap();
        let reqs = captured.lock().unwrap();
        assert!(reqs[0].0.contains("CREATE DATABASE IF NOT EXISTS isogi"));
        assert!(reqs[1].0.contains("ReplacingMergeTree"));
        assert!(
            reqs[2]
                .0
                .contains("INSERT INTO isogi.history FORMAT JSONEachRow")
        );
        assert!(reqs[2].0.contains("\"outbox_id\":7"));
        assert_eq!(reqs[2].1.as_deref(), Some("analyst"));
        assert!(reqs[3].0.contains("ASOF LEFT JOIN"));
        assert!(reqs[3].0.contains("join_use_nulls = 1"));
    }
}

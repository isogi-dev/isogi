use std::collections::{BTreeMap, HashMap};

use isogi_core::{FeatureUpdate, FsError, FsResult, OnlineFeatureRow, OutboxRow};
use isogi_engine::{EntityCheckpoint, TileBucket};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::types::Json as SqlxJson;
use sqlx::{PgPool, Row};

const DEFAULT_PG_POOL_SIZE: u32 = 32;

#[derive(Clone)]
pub struct OnlineStore {
    pool: PgPool,
}

impl OnlineStore {
    pub async fn connect(database_url: &str) -> FsResult<Self> {
        let max_conns = std::env::var("PG_POOL_SIZE")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_PG_POOL_SIZE);
        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .connect(database_url)
            .await
            .map_err(|err| FsError::Internal(format!("postgres connect failed: {err}")))?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn ping(&self) -> FsResult<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(|err| FsError::Internal(format!("postgres ping failed: {err}")))?;
        Ok(())
    }

    pub async fn migrate(&self) -> FsResult<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS feature_registry (
                project     TEXT PRIMARY KEY,
                config_yaml TEXT NOT NULL,
                applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to create feature_registry: {err}")))?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS online_features (
                feature_view TEXT NOT NULL,
                entity_name  TEXT NOT NULL,
                entity_key   TEXT NOT NULL,
                event_ts_ms  BIGINT NOT NULL,
                updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                features     JSONB NOT NULL,
                PRIMARY KEY (entity_key, feature_view)
            )
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to create online_features: {err}")))?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS engine_tile_state (
                feature_view    TEXT NOT NULL,
                entity_key      TEXT NOT NULL,
                max_event_ts_ms BIGINT NOT NULL,
                tiles           JSONB NOT NULL,
                updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (feature_view, entity_key)
            )
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to create engine_tile_state: {err}")))?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS offline_outbox (
                id           BIGSERIAL PRIMARY KEY,
                feature_view TEXT NOT NULL,
                entity_name  TEXT NOT NULL,
                entity_key   TEXT NOT NULL,
                event_ts_ms  BIGINT NOT NULL,
                features     JSONB NOT NULL,
                created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to create offline_outbox: {err}")))?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS ingest_dedup (
                feature_view TEXT NOT NULL,
                event_id     TEXT NOT NULL,
                event_ts_ms  BIGINT NOT NULL,
                created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (feature_view, event_id)
            )
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to create ingest_dedup: {err}")))?;

        Ok(())
    }

    pub async fn apply_config(&self, project: &str, config_yaml: &str) -> FsResult<()> {
        sqlx::query(
            r#"
            INSERT INTO feature_registry (project, config_yaml, applied_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (project) DO UPDATE
            SET config_yaml = EXCLUDED.config_yaml,
                applied_at  = NOW()
            "#,
        )
        .bind(project)
        .bind(config_yaml)
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to save feature registry: {err}")))?;
        Ok(())
    }

    /// Returns the subset of `(feature_view, event_id)` keys that already exist in `ingest_dedup`.
    pub async fn existing_event_ids(
        &self,
        keys: &[(String, String)],
    ) -> FsResult<std::collections::HashSet<(String, String)>> {
        let mut seen = std::collections::HashSet::new();
        if keys.is_empty() {
            return Ok(seen);
        }
        let views: Vec<&str> = keys.iter().map(|(v, _)| v.as_str()).collect();
        let ids: Vec<&str> = keys.iter().map(|(_, id)| id.as_str()).collect();
        let rows = sqlx::query(
            r#"
            SELECT d.feature_view, d.event_id
            FROM ingest_dedup d
            INNER JOIN UNNEST($1::text[], $2::text[]) AS t(fv, eid)
              ON d.feature_view = t.fv AND d.event_id = t.eid
            "#,
        )
        .bind(&views)
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("postgres dedup lookup failed: {err}")))?;

        for row in rows {
            let fv: String = row.get("feature_view");
            let eid: String = row.get("event_id");
            seen.insert((fv, eid));
        }
        Ok(seen)
    }

    pub async fn commit_ingest_batch(
        &self,
        updates: &[FeatureUpdate],
        checkpoints: &[EntityCheckpoint],
        offline_updates: &[FeatureUpdate],
    ) -> FsResult<usize> {
        self.commit_ingest_batch_with_dedup(updates, checkpoints, offline_updates, &[])
            .await
    }

    pub async fn commit_ingest_batch_with_dedup(
        &self,
        updates: &[FeatureUpdate],
        checkpoints: &[EntityCheckpoint],
        offline_updates: &[FeatureUpdate],
        dedup_keys: &[(String, String, i64)],
    ) -> FsResult<usize> {
        if updates.is_empty()
            && checkpoints.is_empty()
            && offline_updates.is_empty()
            && dedup_keys.is_empty()
        {
            return Ok(0);
        }

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|err| FsError::Internal(format!("postgres begin tx failed: {err}")))?;

        if !updates.is_empty() {
            let mut feature_views = Vec::with_capacity(updates.len());
            let mut entity_names = Vec::with_capacity(updates.len());
            let mut entity_keys = Vec::with_capacity(updates.len());
            let mut event_ts_list = Vec::with_capacity(updates.len());
            let mut features_list = Vec::with_capacity(updates.len());

            for u in updates {
                feature_views.push(u.feature_view.as_str());
                entity_names.push(u.entity_name.as_str());
                entity_keys.push(u.entity_key.as_str());
                event_ts_list.push(u.event_ts_ms);
                features_list.push(serde_json::to_value(&u.features).map_err(|err| {
                    FsError::Internal(format!("failed to serialize features JSON: {err}"))
                })?);
            }

            sqlx::query(
                r#"
                INSERT INTO online_features (
                    feature_view, entity_name, entity_key, event_ts_ms, updated_at, features
                )
                SELECT fv, en, ek, ts, NOW(), feat
                FROM UNNEST(
                    $1::text[],
                    $2::text[],
                    $3::text[],
                    $4::bigint[],
                    $5::jsonb[]
                ) AS t(fv, en, ek, ts, feat)
                ON CONFLICT (entity_key, feature_view) DO UPDATE
                SET entity_name = EXCLUDED.entity_name,
                    event_ts_ms = EXCLUDED.event_ts_ms,
                    updated_at  = NOW(),
                    features    = EXCLUDED.features
                WHERE EXCLUDED.event_ts_ms >= online_features.event_ts_ms
                "#,
            )
            .bind(&feature_views)
            .bind(&entity_names)
            .bind(&entity_keys)
            .bind(&event_ts_list)
            .bind(&features_list)
            .execute(&mut *tx)
            .await
            .map_err(|err| FsError::Internal(format!("postgres upsert features failed: {err}")))?;
        }

        if !checkpoints.is_empty() {
            let mut feature_views = Vec::with_capacity(checkpoints.len());
            let mut entity_keys = Vec::with_capacity(checkpoints.len());
            let mut max_ts_list = Vec::with_capacity(checkpoints.len());
            let mut tiles_list = Vec::with_capacity(checkpoints.len());

            for cp in checkpoints {
                feature_views.push(cp.feature_view.as_str());
                entity_keys.push(cp.entity_key.as_str());
                max_ts_list.push(cp.max_event_ts_ms);
                tiles_list.push(serde_json::to_value(&cp.tiles).map_err(|err| {
                    FsError::Internal(format!("failed to serialize tile checkpoint: {err}"))
                })?);
            }

            sqlx::query(
                r#"
                INSERT INTO engine_tile_state (
                    feature_view, entity_key, max_event_ts_ms, tiles, updated_at
                )
                SELECT fv, ek, ts, tiles, NOW()
                FROM UNNEST(
                    $1::text[],
                    $2::text[],
                    $3::bigint[],
                    $4::jsonb[]
                ) AS t(fv, ek, ts, tiles)
                ON CONFLICT (feature_view, entity_key) DO UPDATE
                SET max_event_ts_ms = EXCLUDED.max_event_ts_ms,
                    tiles           = EXCLUDED.tiles,
                    updated_at      = NOW()
                WHERE EXCLUDED.max_event_ts_ms >= engine_tile_state.max_event_ts_ms
                "#,
            )
            .bind(&feature_views)
            .bind(&entity_keys)
            .bind(&max_ts_list)
            .bind(&tiles_list)
            .execute(&mut *tx)
            .await
            .map_err(|err| {
                FsError::Internal(format!("postgres upsert tile checkpoints failed: {err}"))
            })?;
        }

        if !offline_updates.is_empty() {
            let mut feature_views = Vec::with_capacity(offline_updates.len());
            let mut entity_names = Vec::with_capacity(offline_updates.len());
            let mut entity_keys = Vec::with_capacity(offline_updates.len());
            let mut event_ts_list = Vec::with_capacity(offline_updates.len());
            let mut features_list = Vec::with_capacity(offline_updates.len());

            for u in offline_updates {
                feature_views.push(u.feature_view.as_str());
                entity_names.push(u.entity_name.as_str());
                entity_keys.push(u.entity_key.as_str());
                event_ts_list.push(u.event_ts_ms);
                features_list.push(serde_json::to_value(&u.features).map_err(|err| {
                    FsError::Internal(format!("failed to serialize outbox features JSON: {err}"))
                })?);
            }

            sqlx::query(
                r#"
                INSERT INTO offline_outbox (
                    feature_view, entity_name, entity_key, event_ts_ms, features
                )
                SELECT fv, en, ek, ts, feat
                FROM UNNEST(
                    $1::text[],
                    $2::text[],
                    $3::text[],
                    $4::bigint[],
                    $5::jsonb[]
                ) WITH ORDINALITY AS t(fv, en, ek, ts, feat, ord)
                ORDER BY ord
                "#,
            )
            .bind(&feature_views)
            .bind(&entity_names)
            .bind(&entity_keys)
            .bind(&event_ts_list)
            .bind(&features_list)
            .execute(&mut *tx)
            .await
            .map_err(|err| FsError::Internal(format!("postgres outbox insert failed: {err}")))?;
        }

        if !dedup_keys.is_empty() {
            let views: Vec<&str> = dedup_keys.iter().map(|(v, _, _)| v.as_str()).collect();
            let ids: Vec<&str> = dedup_keys.iter().map(|(_, id, _)| id.as_str()).collect();
            let ts_list: Vec<i64> = dedup_keys.iter().map(|(_, _, ts)| *ts).collect();

            sqlx::query(
                r#"
                INSERT INTO ingest_dedup (feature_view, event_id, event_ts_ms)
                SELECT fv, eid, ts
                FROM UNNEST($1::text[], $2::text[], $3::bigint[]) AS t(fv, eid, ts)
                ON CONFLICT (feature_view, event_id) DO NOTHING
                "#,
            )
            .bind(&views)
            .bind(&ids)
            .bind(&ts_list)
            .execute(&mut *tx)
            .await
            .map_err(|err| FsError::Internal(format!("postgres dedup insert failed: {err}")))?;
        }

        tx.commit()
            .await
            .map_err(|err| FsError::Internal(format!("postgres commit failed: {err}")))?;

        Ok(offline_updates.len())
    }

    pub async fn fetch_outbox_batch(&self, limit: i64) -> FsResult<Vec<OutboxRow>> {
        let rows = sqlx::query(
            r#"
            SELECT id, feature_view, entity_name, entity_key, event_ts_ms, features
            FROM offline_outbox
            ORDER BY id ASC
            LIMIT $1
            "#,
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("postgres fetch outbox failed: {err}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let id: i64 = row.get("id");
            let feature_view: String = row.get("feature_view");
            let entity_name: String = row.get("entity_name");
            let entity_key: String = row.get("entity_key");
            let event_ts_ms: i64 = row.get("event_ts_ms");
            let features_val: Value = row.get("features");
            let features: BTreeMap<String, Option<f64>> = serde_json::from_value(features_val)
                .map_err(|err| {
                    FsError::Internal(format!("corrupt outbox payload for id={id}: {err}"))
                })?;
            out.push(OutboxRow {
                id,
                update: FeatureUpdate {
                    feature_view,
                    entity_name,
                    entity_key,
                    event_ts_ms,
                    features,
                },
            });
        }
        Ok(out)
    }

    pub async fn delete_outbox_ids(&self, ids: &[i64]) -> FsResult<u64> {
        if ids.is_empty() {
            return Ok(0);
        }
        let res = sqlx::query("DELETE FROM offline_outbox WHERE id = ANY($1)")
            .bind(ids)
            .execute(&self.pool)
            .await
            .map_err(|err| FsError::Internal(format!("postgres delete outbox failed: {err}")))?;
        Ok(res.rows_affected())
    }

    pub async fn pending_outbox_count(&self) -> FsResult<i64> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM offline_outbox")
            .fetch_one(&self.pool)
            .await
            .map_err(|err| FsError::Internal(format!("postgres count outbox failed: {err}")))?;
        Ok(count)
    }

    /// Deletes `ingest_dedup` rows older than `max_age_secs` based on ingestion wall-clock time
    /// (`created_at`), so late historical backfill events are not prematurely evicted.
    pub async fn prune_dedup_older_than_secs(&self, max_age_secs: f64) -> FsResult<u64> {
        let res = sqlx::query(
            "DELETE FROM ingest_dedup WHERE created_at < NOW() - ($1::double precision * INTERVAL '1 second')",
        )
        .bind(max_age_secs.max(0.0))
        .execute(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("postgres prune ingest_dedup failed: {err}")))?;
        Ok(res.rows_affected())
    }

    pub async fn load_checkpoints(&self, feature_view: &str) -> FsResult<Vec<EntityCheckpoint>> {
        let rows = sqlx::query(
            r#"
            SELECT feature_view, entity_key, max_event_ts_ms, tiles
            FROM engine_tile_state
            WHERE feature_view = $1
            "#,
        )
        .bind(feature_view)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("failed to load tile checkpoints: {err}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let fv: String = row.get("feature_view");
            let ek: String = row.get("entity_key");
            let max_event_ts_ms: i64 = row.get("max_event_ts_ms");
            let tiles_val: Value = row.get("tiles");
            let tiles: BTreeMap<i64, TileBucket> =
                serde_json::from_value(tiles_val).map_err(|err| {
                    FsError::Internal(format!("corrupt tile checkpoint for {fv}/{ek}: {err}"))
                })?;
            out.push(EntityCheckpoint {
                feature_view: fv,
                entity_key: ek,
                max_event_ts_ms,
                tiles,
            });
        }
        Ok(out)
    }

    pub async fn get_online_features(
        &self,
        feature_view: &str,
        entity_keys: &[String],
        requested_features: &[String],
    ) -> FsResult<Vec<OnlineFeatureRow>> {
        if entity_keys.is_empty() {
            return Ok(Vec::new());
        }

        // Fast path for single-key lookups: avoids array binding and intermediate HashMap.
        if entity_keys.len() == 1 {
            let key = &entity_keys[0];
            let row = sqlx::query(
                r#"
                SELECT event_ts_ms, features
                FROM online_features
                WHERE feature_view = $1
                  AND entity_key = $2
                "#,
            )
            .bind(feature_view)
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|err| FsError::Internal(format!("postgres online lookup failed: {err}")))?;

            let (event_ts_ms, features) = match row {
                Some(r) => {
                    let ts: i64 = r.get("event_ts_ms");
                    let SqlxJson(mut stored): SqlxJson<BTreeMap<String, Option<f64>>> =
                        r.get("features");
                    let out = project_features(&mut stored, requested_features);
                    (Some(ts), out)
                }
                None => (None, empty_features(requested_features)),
            };

            return Ok(vec![OnlineFeatureRow {
                entity_key: key.clone(),
                event_ts_ms,
                features,
                stale: None,
                age_ms: None,
            }]);
        }

        let rows = sqlx::query(
            r#"
            SELECT entity_key, event_ts_ms, features
            FROM online_features
            WHERE feature_view = $1
              AND entity_key = ANY($2)
            "#,
        )
        .bind(feature_view)
        .bind(entity_keys)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("postgres online lookup failed: {err}")))?;

        let mut by_key: HashMap<String, (i64, BTreeMap<String, Option<f64>>)> =
            HashMap::with_capacity(rows.len());
        for row in rows {
            let key: String = row.get("entity_key");
            let ts: i64 = row.get("event_ts_ms");
            let SqlxJson(stored): SqlxJson<BTreeMap<String, Option<f64>>> = row.get("features");
            by_key.insert(key, (ts, stored));
        }

        let no_dup_keys = by_key.len() == entity_keys.len();
        let mut results = Vec::with_capacity(entity_keys.len());
        for key in entity_keys {
            let (event_ts_ms, features) = if no_dup_keys {
                if let Some((ts, mut stored)) = by_key.remove(key) {
                    (Some(ts), project_features(&mut stored, requested_features))
                } else {
                    (None, empty_features(requested_features))
                }
            } else if let Some((ts, stored)) = by_key.get(key) {
                (Some(*ts), project_features_ref(stored, requested_features))
            } else {
                (None, empty_features(requested_features))
            };

            results.push(OnlineFeatureRow {
                entity_key: key.clone(),
                event_ts_ms,
                features,
                stale: None,
                age_ms: None,
            });
        }

        Ok(results)
    }

    /// Fetches multiple `(feature_view, entity_key)` pairs in a **single** Postgres round-trip
    /// using the `(entity_key, feature_view)` primary key.
    pub async fn get_online_features_batch(
        &self,
        feature_views: &[String],
        entity_keys: &[String],
    ) -> FsResult<HashMap<(String, String), (i64, BTreeMap<String, Option<f64>>)>> {
        let mut out = HashMap::new();
        if feature_views.is_empty() || entity_keys.is_empty() {
            return Ok(out);
        }

        let rows = sqlx::query(
            r#"
            SELECT feature_view, entity_key, event_ts_ms, features
            FROM online_features
            WHERE entity_key = ANY($1)
              AND feature_view = ANY($2)
            "#,
        )
        .bind(entity_keys)
        .bind(feature_views)
        .fetch_all(&self.pool)
        .await
        .map_err(|err| FsError::Internal(format!("postgres batch online lookup failed: {err}")))?;

        for row in rows {
            let fv: String = row.get("feature_view");
            let ek: String = row.get("entity_key");
            let ts: i64 = row.get("event_ts_ms");
            let SqlxJson(stored): SqlxJson<BTreeMap<String, Option<f64>>> = row.get("features");
            out.insert((fv, ek), (ts, stored));
        }

        Ok(out)
    }
}

fn empty_features(requested: &[String]) -> BTreeMap<String, Option<f64>> {
    let mut out = BTreeMap::new();
    for name in requested {
        out.insert(name.clone(), None);
    }
    out
}

fn project_features(
    stored: &mut BTreeMap<String, Option<f64>>,
    requested: &[String],
) -> BTreeMap<String, Option<f64>> {
    // Fast path: reuse decoded map directly when every requested key is present and sizes match.
    if stored.len() == requested.len() && requested.iter().all(|name| stored.contains_key(name)) {
        return std::mem::take(stored);
    }
    project_features_ref(stored, requested)
}

fn project_features_ref(
    stored: &BTreeMap<String, Option<f64>>,
    requested: &[String],
) -> BTreeMap<String, Option<f64>> {
    let mut out = BTreeMap::new();
    for name in requested {
        out.insert(name.clone(), stored.get(name).copied().flatten());
    }
    out
}

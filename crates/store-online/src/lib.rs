use std::collections::{BTreeMap, HashMap};

use isogi_core::{FeatureUpdate, FsError, FsResult, OnlineFeatureRow, OutboxRow};
use isogi_engine::{EntityCheckpoint, TileBucket};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

#[derive(Clone)]
pub struct OnlineStore {
    pool: PgPool,
}

impl OnlineStore {
    pub async fn connect(database_url: &str) -> FsResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(16)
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
                PRIMARY KEY (feature_view, entity_key)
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

    pub async fn commit_ingest_batch(
        &self,
        updates: &[FeatureUpdate],
        checkpoints: &[EntityCheckpoint],
        offline_updates: &[FeatureUpdate],
    ) -> FsResult<usize> {
        if updates.is_empty() && checkpoints.is_empty() && offline_updates.is_empty() {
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
                ON CONFLICT (feature_view, entity_key) DO UPDATE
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

        let mut by_key: HashMap<String, (i64, Value)> = HashMap::with_capacity(rows.len());
        for row in rows {
            let key: String = row.get("entity_key");
            let ts: i64 = row.get("event_ts_ms");
            let features: Value = row.get("features");
            by_key.insert(key, (ts, features));
        }

        let mut results = Vec::with_capacity(entity_keys.len());
        for key in entity_keys {
            let mut features = BTreeMap::new();
            let event_ts_ms = if let Some((ts, val)) = by_key.get(key) {
                let obj = val.as_object();
                for name in requested_features {
                    let v = obj.and_then(|m| m.get(name)).and_then(|x| x.as_f64());
                    features.insert(name.clone(), v);
                }
                Some(*ts)
            } else {
                for name in requested_features {
                    features.insert(name.clone(), None);
                }
                None
            };

            results.push(OnlineFeatureRow {
                entity_key: key.clone(),
                event_ts_ms,
                features,
            });
        }

        Ok(results)
    }
}

use chrono::{DateTime, Utc};
use parseon_core::ports::storage::RegistryError;
use sqlx::{FromRow, PgPool};

use crate::dyn_table;
use crate::pg_types;
use parseon_core::ports::RegisteredChain;
use parseon_core::{Chain, ChainAnchor, Url};
use sqlx::types::Json;
type AppResult<T> = anyhow::Result<T>;

#[derive(Clone, FromRow)]
pub(crate) struct ChainRecord {
    pub anchor: Option<Json<ChainAnchor>>,
    pub suspended: bool,
    pub last_conflict: Option<Json<parseon_core::CheckpointMismatch>>,
    pub chain_id: i64,
    pub rpc_url: String,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl ChainRecord {
    pub(crate) fn rpc_url(&self) -> anyhow::Result<Url> {
        Ok(self.rpc_url.parse()?)
    }

    pub(crate) fn registered(&self) -> anyhow::Result<RegisteredChain> {
        Ok(RegisteredChain {
            suspended: self.suspended,
            last_conflict: self.last_conflict.as_ref().map(|value| value.0),
            anchor: self.anchor.as_ref().map(|anchor| anchor.0),
            chain: Chain::new(pg_types::from_i64(self.chain_id, "chain id")?),
            rpc_url: self.rpc_url()?,
            enabled: self.enabled,
        })
    }
}

pub(crate) async fn create(
    pool: &PgPool,
    chain: Chain,
    rpc_url: &Url,
    enabled: bool,
    anchor: ChainAnchor,
) -> AppResult<ChainRecord> {
    let chain_id = pg_types::to_i64(chain.id, "chain id")?;
    Ok(sqlx::query_as::<_, ChainRecord>(
        "INSERT INTO chains (chain_id, rpc_url, enabled, anchor)
           VALUES ($1, $2, $3, $4) ON CONFLICT (chain_id) DO NOTHING
           RETURNING *",
    )
    .bind(chain_id)
    .bind(rpc_url.as_str())
    .bind(enabled)
    .bind(Json(anchor))
    .fetch_optional(pool)
    .await?
    .ok_or(RegistryError::Conflict("chain already registered"))?)
}

pub(crate) async fn list(pool: &PgPool) -> AppResult<Vec<ChainRecord>> {
    Ok(sqlx::query_as::<_, ChainRecord>("SELECT * FROM chains ORDER BY chain_id")
        .fetch_all(pool)
        .await?)
}

pub(crate) async fn get(pool: &PgPool, chain_id: u64) -> AppResult<ChainRecord> {
    let chain_id = pg_types::to_i64(chain_id, "chain id")?;
    sqlx::query_as::<_, ChainRecord>("SELECT * FROM chains WHERE chain_id = $1")
        .bind(chain_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| anyhow::Error::new(RegistryError::NotFound("chain")))
}

pub(crate) async fn update(
    pool: &PgPool,
    chain_id: u64,
    rpc_url: Option<&Url>,
    enabled: Option<bool>,
    anchor: Option<ChainAnchor>,
    observed_conflict: Option<parseon_core::CheckpointMismatch>,
    observed_url: &Url,
) -> AppResult<ChainRecord> {
    let chain_id = pg_types::to_i64(chain_id, "chain id")?;
    sqlx::query_as::<_, ChainRecord>(
        "UPDATE chains
           SET rpc_url = COALESCE($1, rpc_url),
               enabled = COALESCE($2, enabled),
               writer_until = CASE WHEN COALESCE($1,rpc_url) <> rpc_url OR COALESCE($2,enabled) <> enabled THEN '-infinity'::timestamptz ELSE writer_until END,
               suspended = CASE WHEN $2 IS TRUE THEN FALSE ELSE suspended END,
               anchor = COALESCE(anchor, $4),
               updated_at = NOW()
           WHERE chain_id = $3 AND ($4 IS NULL OR anchor IS NULL OR anchor = $4)
             AND last_conflict IS NOT DISTINCT FROM $5 AND rpc_url = $6
           RETURNING *",
    )
    .bind(rpc_url.map(Url::as_str))
    .bind(enabled)
    .bind(chain_id)
    .bind(anchor.map(Json))
    .bind(observed_conflict.map(Json)).bind(observed_url.as_str())
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| anyhow::Error::new(RegistryError::Conflict("chain changed during verification")))
}

pub(crate) async fn delete(pool: &PgPool, chain_id: u64) -> AppResult<()> {
    let chain_id = pg_types::to_i64(chain_id, "chain id")?;
    let mut tx = pool.begin().await?;
    let exists: Option<i64> =
        sqlx::query_scalar("SELECT chain_id FROM chains WHERE chain_id = $1 FOR UPDATE")
            .bind(chain_id)
            .fetch_optional(&mut *tx)
            .await?;
    if exists.is_none() {
        return Err(RegistryError::NotFound("chain").into());
    }

    let monitor_ids: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM monitors WHERE chain_id = $1 ORDER BY id FOR UPDATE")
            .bind(chain_id)
            .fetch_all(&mut *tx)
            .await?;
    sqlx::query("DELETE FROM monitor_publications WHERE monitor_id=ANY($1)")
        .bind(&monitor_ids)
        .execute(&mut *tx)
        .await?;
    for monitor_id in monitor_ids {
        dyn_table::drop_result_table(&mut tx, monitor_id).await?;
    }
    sqlx::query("DELETE FROM chains WHERE chain_id = $1").bind(chain_id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

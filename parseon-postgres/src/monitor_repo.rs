use chrono::{DateTime, Utc};
use parseon_core::ports::storage::RegistryError;
use serde::{Deserialize, Serialize};
use sqlx::types::Json;
use sqlx::{FromRow, PgPool};

use crate::{dyn_table, pg_types};
use parseon_core::abi::{AbiParam, parse_abi_type};
use parseon_core::filter::FilterExpression;
use parseon_core::ports::{MonitorKind, NewMonitor};
use parseon_core::{ChainId, MonitorId, Target};
type AppResult<T> = anyhow::Result<T>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredParam {
    pub name: String,
    pub sol_type: String,
    #[serde(default)]
    pub indexed: bool,
}

impl StoredParam {
    pub(crate) fn to_abi(&self) -> Result<AbiParam, parseon_core::abi::AbiError> {
        Ok(AbiParam::new(self.name.clone(), parse_abi_type(&self.sol_type)?)?
            .with_indexed(self.indexed))
    }
}

#[derive(Debug, Clone, FromRow)]
pub(crate) struct MonitorRecord {
    #[sqlx(default)]
    pub active_id: Option<i64>,
    pub decode_policy: String,
    pub definition: Option<Json<parseon_core::ports::storage::DefinitionMetadata>>,
    pub id: i64,
    pub chain_id: i64,
    pub address: Vec<u8>,
    pub kind: String,
    pub signature_hash: Option<Vec<u8>>,
    pub param_schema: Json<Vec<StoredParam>>,
    pub start_block: i64,
    pub end_block: Option<i64>,
    pub generation: i64,
    pub cursor_hash: Option<Vec<u8>>,
    pub cursor: Option<i64>,
    pub completed: bool,
    pub enabled: bool,
    pub filter_ast: Option<Json<FilterExpression>>,
    pub filter_version: Option<i16>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub(crate) async fn create_prepared(pool: &PgPool, input: &NewMonitor) -> AppResult<MonitorRecord> {
    let (address, kind, signature_hash, abi_params) = match &input.target {
        Target::AddressActivity(address) => {
            (address.as_slice(), MonitorKind::AddressActivity, None, &[][..])
        }
        Target::Call(target) => (
            target.address.as_slice(),
            MonitorKind::Call,
            Some(target.selector.as_slice()),
            target.inputs.as_slice(),
        ),
        Target::Event(target) => (
            target.address.as_slice(),
            MonitorKind::Event,
            Some(target.topic0.as_slice()),
            target.params.as_slice(),
        ),
    };
    let params = abi_params
        .iter()
        .map(|param| StoredParam {
            name: param.name.clone(),
            sol_type: param.sol_type(),
            indexed: param.indexed,
        })
        .collect::<Vec<_>>();
    let chain_id = pg_types::to_i64(input.chain.id, "chain id")?;
    let start_block = pg_types::to_i64(input.start_block, "start block")?;
    let end_block =
        input.end_block.map(|block| pg_types::to_i64(block, "end block")).transpose()?;
    let (filter_ast, filter_version) = input
        .filter
        .as_ref()
        .map_or((None, None), |filter| (Some(Json(&filter.expression)), Some(filter.version)));
    let mut tx = pool.begin().await?;
    let chain_exists: Option<i64> =
        sqlx::query_scalar("SELECT chain_id FROM chains WHERE chain_id = $1 FOR KEY SHARE")
            .bind(chain_id)
            .fetch_optional(&mut *tx)
            .await?;
    anyhow::ensure!(chain_exists.is_some(), RegistryError::NotFound("chain"));
    if let Some(origin) = input.definition.rebuild {
        sqlx::query("SELECT id FROM monitors WHERE id=$1 FOR KEY SHARE")
            .bind(pg_types::to_i64(origin.monitor_id, "monitor id")?)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(RegistryError::NotFound("monitor"))?;
    }
    let row = sqlx::query_as::<_, MonitorRecord>(
        "INSERT INTO monitors
             (chain_id, address, kind, signature_hash, param_schema, start_block, end_block,
              filter_ast, filter_version, decode_policy, definition, generation)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
           ON CONFLICT DO NOTHING
           RETURNING *",
    )
    .bind(chain_id)
    .bind(address)
    .bind(kind.as_str())
    .bind(signature_hash)
    .bind(Json(&params))
    .bind(start_block)
    .bind(end_block)
    .bind(filter_ast)
    .bind(filter_version)
    .bind(input.decode_policy.as_str())
    .bind(Json(&input.definition))
    .bind(input.definition.initial_generation()?)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        let manifest = input
            .definition
            .manifest
            .as_ref()
            .ok_or(RegistryError::Conflict("monitor already exists"))?;
        let existing = sqlx::query_as::<_, MonitorRecord>(MANIFEST_QUERY)
            .bind(&manifest.name)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(RegistryError::Conflict("manifest changed concurrently"))?;
        anyhow::ensure!(
            existing.definition.as_ref().and_then(|d| d.manifest.as_ref()) == Some(manifest),
            RegistryError::Conflict("manifest name belongs to a different definition")
        );
        tx.commit().await?;
        return Ok(existing);
    };
    dyn_table::create_result_table(&mut tx, row.id, &row.kind, &params).await?;
    tx.commit().await?;
    Ok(row)
}

pub(crate) const MANIFEST_QUERY: &str = "SELECT m.*,p.active_id FROM monitors m LEFT JOIN monitor_publications p ON p.monitor_id=m.id WHERE definition->'manifest'->>'name' = $1";

pub(crate) async fn list(
    pool: &PgPool,
    chain_id: Option<ChainId>,
) -> AppResult<Vec<MonitorRecord>> {
    let chain_id = chain_id.map(|id| pg_types::to_i64(id, "chain id")).transpose()?;
    let rows = sqlx::query_as::<_, MonitorRecord>(
        "SELECT m.*,p.active_id FROM monitors m LEFT JOIN monitor_publications p ON p.monitor_id=m.id WHERE ($1::BIGINT IS NULL OR chain_id = $1) ORDER BY m.id",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub(crate) async fn count(pool: &PgPool) -> AppResult<usize> {
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM monitors").fetch_one(pool).await?;
    Ok(usize::try_from(count)?)
}

pub(crate) async fn get(pool: &PgPool, id: MonitorId) -> AppResult<MonitorRecord> {
    let id = pg_types::to_monitor_id(id)?;
    let row = sqlx::query_as::<_, MonitorRecord>("SELECT m.*,p.active_id FROM monitors m LEFT JOIN monitor_publications p ON p.monitor_id=m.id WHERE m.id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?
        .ok_or(RegistryError::NotFound("monitor"))?;
    Ok(row)
}

pub(crate) async fn delete(pool: &PgPool, id: MonitorId) -> AppResult<()> {
    let id = pg_types::to_monitor_id(id)?;
    let mut tx = pool.begin().await?;
    let current =
        sqlx::query_as::<_, MonitorRecord>("SELECT * FROM monitors WHERE id = $1 FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| anyhow::Error::new(RegistryError::NotFound("monitor")))?;

    let active: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM monitor_publications WHERE active_id=$1)")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
    anyhow::ensure!(!active, RegistryError::Conflict("monitor is a published revision"));
    let members = revision_ids(&mut tx, current.id).await?;
    sqlx::query("DELETE FROM monitor_publications WHERE monitor_id=$1")
        .bind(current.id)
        .execute(&mut *tx)
        .await?;
    for &physical in &members {
        dyn_table::drop_result_table(&mut tx, physical).await?;
    }
    sqlx::query("DELETE FROM monitors WHERE id=ANY($1)").bind(&members).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn revision_ids(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    logical_id: i64,
) -> AppResult<Vec<i64>> {
    Ok(sqlx::query_scalar("SELECT id FROM monitors WHERE id=$1 OR definition->'rebuild'->>'monitor_id'=$1::bigint::text ORDER BY id FOR KEY SHARE")
        .bind(logical_id).fetch_all(&mut **tx).await?)
}

pub(crate) async fn lock_publication(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    logical_id: i64,
) -> AppResult<Option<i64>> {
    let shadow: bool = sqlx::query_scalar("SELECT definition->'rebuild'->>'monitor_id' IS NOT NULL FROM monitors WHERE id=$1 FOR UPDATE")
        .bind(logical_id).fetch_optional(&mut **tx).await?.ok_or(RegistryError::NotFound("monitor"))?;
    anyhow::ensure!(
        !shadow,
        RegistryError::Conflict("manage revisions through their logical monitor")
    );
    Ok(sqlx::query_scalar("SELECT active_id FROM monitor_publications WHERE monitor_id=$1")
        .bind(logical_id)
        .fetch_optional(&mut **tx)
        .await?)
}

pub(crate) async fn set_enabled(
    pool: &PgPool,
    id: MonitorId,
    enabled: bool,
) -> AppResult<MonitorRecord> {
    let id = pg_types::to_monitor_id(id)?;
    let mut tx = pool.begin().await?;
    let id = lock_publication(&mut tx, id).await?.unwrap_or(id);
    let row = sqlx::query_as::<_, MonitorRecord>(
        "UPDATE monitors
             SET generation = generation + (enabled <> $1)::int, enabled = $1, updated_at = NOW()
           WHERE id = $2
           RETURNING *",
    )
    .bind(enabled)
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(RegistryError::NotFound("monitor"))?;
    tx.commit().await?;
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::StoredParam;

    #[test]
    fn persists_only_semantic_abi_fields() {
        let param =
            StoredParam { name: "value".into(), sol_type: "uint256".into(), indexed: false };
        assert_eq!(
            serde_json::to_value(&param).unwrap(),
            serde_json::json!({"name": "value", "sol_type": "uint256", "indexed": false})
        );
        assert_eq!(param.to_abi().unwrap().sol_type(), "uint256");
        assert!(
            serde_json::from_value::<StoredParam>(serde_json::json!({
                "name": "value",
                "sol_type": "uint256",
                "sql_kind": "numeric"
            }))
            .is_err()
        );
    }
}

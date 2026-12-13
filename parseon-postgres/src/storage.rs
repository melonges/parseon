use async_trait::async_trait;
use sqlx::PgPool;
use std::collections::HashMap;

use parseon_core::commands::ResultQuery;
use parseon_core::filter::{Filter, FilterDefinition};
use parseon_core::monitor::{CompiledDescriptor, DescriptorCache, Monitor};
use parseon_core::ports::{
    BlockCommit, ChainRecord as CoreChainRecord, ChainRepository, ChainUpdate, DeletionImpact,
    DeletionTarget, IndexStorage, MonitorRecord as CoreMonitorRecord, MonitorRepository, NewChain,
    NewMonitor, RegisteredChain, ResultRecord, ResultRepository,
};
use parseon_core::{CallTarget, Chain, Cursor, DecodedResult, EventTarget, MonitorId, Target};

use super::dyn_table::{CallResultInput, EventResultInput};
use super::{chain_repo, dyn_table, monitor_repo, pg_types};

#[derive(Clone)]
pub struct PostgresStorage {
    pub(crate) pool: PgPool,
    descriptors: DescriptorCache,
    outbox: Option<parseon_core::ports::sink::OutboxConfig>,
}

impl PostgresStorage {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool, outbox: None, descriptors: DescriptorCache::default() }
    }

    #[must_use]
    pub fn with_outbox(mut self, config: parseon_core::ports::sink::OutboxConfig) -> Self {
        self.outbox = Some(config);
        self
    }

    fn target(row: &monitor_repo::MonitorRecord) -> anyhow::Result<Target> {
        let address = pg_types::address(&row.address)?;
        let params = row
            .param_schema
            .0
            .iter()
            .map(monitor_repo::StoredParam::to_abi)
            .collect::<Result<Vec<_>, _>>()?;
        match row.kind.as_str() {
            "address_activity" => Ok(Target::AddressActivity(address)),
            "call" => Ok(Target::Call(CallTarget {
                address,
                selector: pg_types::selector(row.signature_hash.as_deref().unwrap_or_default())?,
                inputs: params,
            })),
            "event" => Ok(Target::Event(EventTarget {
                address,
                topic0: pg_types::b256(
                    row.signature_hash.as_deref().unwrap_or_default(),
                    "event topic0",
                )?,
                params,
            })),
            kind => anyhow::bail!("invalid monitor kind {kind}"),
        }
    }

    fn compile_descriptor(row: &monitor_repo::MonitorRecord) -> anyhow::Result<CompiledDescriptor> {
        let target = Self::target(row)?;
        let filter = match (row.filter_ast.as_ref(), row.filter_version) {
            (None, None) => Filter::All,
            (Some(filter), Some(version)) => {
                FilterDefinition { version, expression: filter.0.clone() }.compile(&target)?
            }
            _ => anyhow::bail!("monitor {} has incomplete filter state", row.id),
        };
        Ok(CompiledDescriptor { target: target.into(), filter: filter.into() })
    }

    fn to_monitor(
        row: &monitor_repo::MonitorRecord,
        cached: Option<CompiledDescriptor>,
    ) -> anyhow::Result<Monitor> {
        let CompiledDescriptor { target, filter } = match cached {
            Some(descriptor) => descriptor,
            None => Self::compile_descriptor(row)?,
        };
        Ok(Monitor {
            activation: row.definition.as_ref().map_or_else(Default::default, |d| d.activation),
            delivery: parseon_core::ports::storage::DefinitionMetadata::delivery(
                row.definition.as_ref().map(|d| &d.0),
            )?,
            id: pg_types::from_monitor_id(row.id)?,
            chain: Chain::new(pg_types::from_i64(row.chain_id, "chain id")?),
            target,
            start_block: pg_types::from_i64(row.start_block, "start block")?,
            end_block: row
                .end_block
                .map(|value| pg_types::from_i64(value, "end block"))
                .transpose()?,
            decode_policy: row.decode_policy.parse()?,
            generation: row.generation,
            cursor_hash: row
                .cursor_hash
                .as_deref()
                .map(|hash| pg_types::b256(hash, "cursor hash"))
                .transpose()?,
            cursor: Cursor(
                row.cursor.map(|value| pg_types::from_i64(value, "cursor")).transpose()?,
            ),
            completed: row.completed,
            enabled: row.enabled,
            filter,
        })
    }

    fn chain_record(row: &chain_repo::ChainRecord) -> anyhow::Result<CoreChainRecord> {
        let rpc_url = row.rpc_url()?;
        Ok(CoreChainRecord {
            suspended: row.suspended,
            last_conflict: row.last_conflict.as_ref().map(|value| value.0),
            anchor: row.anchor.as_ref().map(|anchor| anchor.0),
            chain: Chain::new(pg_types::from_i64(row.chain_id, "chain id")?),
            rpc_url,
            enabled: row.enabled,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }

    fn monitor_record(mut row: monitor_repo::MonitorRecord) -> anyhow::Result<CoreMonitorRecord> {
        let filter = match (row.filter_ast.take(), row.filter_version) {
            (None, None) => None,
            (Some(filter), Some(version)) => {
                Some(FilterDefinition { version, expression: filter.0 })
            }
            _ => anyhow::bail!("monitor {} has incomplete filter state", row.id),
        };
        Ok(CoreMonitorRecord {
            active_revision: row.active_id.map(pg_types::from_monitor_id).transpose()?,
            id: pg_types::from_monitor_id(row.id)?,
            chain: Chain::new(pg_types::from_i64(row.chain_id, "chain id")?),
            target: Self::target(&row)?,
            definition: row.definition.take().map(|value| value.0),
            start_block: pg_types::from_i64(row.start_block, "start block")?,
            end_block: row
                .end_block
                .map(|value| pg_types::from_i64(value, "end block"))
                .transpose()?,
            decode_policy: row.decode_policy.parse()?,
            generation: row.generation,
            cursor_hash: row
                .cursor_hash
                .as_deref()
                .map(|hash| pg_types::b256(hash, "cursor hash"))
                .transpose()?,
            cursor: row.cursor.map(|value| pg_types::from_i64(value, "cursor")).transpose()?,
            completed: row.completed,
            enabled: row.enabled,
            filter,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

#[async_trait]
impl IndexStorage for PostgresStorage {
    async fn published_boundary(
        &self,
        chain: Chain,
    ) -> anyhow::Result<Option<parseon_core::BlockRef>> {
        let value: Option<sqlx::types::Json<parseon_core::BlockRef>> =
            sqlx::query_scalar("SELECT published_boundary FROM chains WHERE chain_id = $1")
                .bind(pg_types::to_i64(chain.id, "chain id")?)
                .fetch_one(&self.pool)
                .await?;
        Ok(value.map(|value| value.0))
    }

    async fn acquire_writer(
        &self,
        chain: Chain,
        owner: &str,
        endpoint: Option<&parseon_core::Url>,
    ) -> anyhow::Result<Option<i64>> {
        Ok(sqlx::query_scalar(
            "UPDATE chains SET writer_epoch = CASE WHEN writer_owner = $2 AND writer_until > clock_timestamp()
                    THEN writer_epoch ELSE writer_epoch + 1 END,
                writer_owner = $2, writer_until = clock_timestamp() + $3::bigint * interval '1 millisecond'
             WHERE chain_id = $1 AND enabled AND ($4::text IS NULL OR rpc_url = $4) AND (writer_owner = $2 OR writer_until <= clock_timestamp())
             RETURNING writer_epoch"
        ).bind(pg_types::to_i64(chain.id, "chain id")?).bind(owner)
            .bind(parseon_core::ports::storage::WRITER_LEASE_MILLIS).bind(endpoint.map(parseon_core::Url::as_str))
            .fetch_optional(&self.pool).await?)
    }

    async fn release_writer(&self, chain: Chain, owner: &str) -> anyhow::Result<()> {
        self.descriptors.remove(chain);
        sqlx::query("UPDATE chains SET writer_owner = NULL, writer_until = '-infinity' WHERE chain_id = $1 AND writer_owner = $2")
            .bind(pg_types::to_i64(chain.id, "chain id")?).bind(owner).execute(&self.pool).await?;
        Ok(())
    }

    async fn load_monitors(&self, chain: Chain) -> anyhow::Result<Vec<Monitor>> {
        let rows = sqlx::query_as::<_, monitor_repo::MonitorRecord>(
            "SELECT * FROM monitors WHERE chain_id = $1 AND enabled AND NOT completed ORDER BY id",
        )
        .bind(pg_types::to_i64(chain.id, "chain id")?)
        .fetch_all(&self.pool)
        .await?;
        self.descriptors.refresh(chain, rows, |row| (row.id, row.generation), Self::to_monitor)
    }

    async fn commit_block(&self, commit: &BlockCommit) -> anyhow::Result<()> {
        let deadline = std::time::Duration::from_secs(30);
        if let Ok(outcome) = tokio::time::timeout(deadline, self.write_span(commit)).await {
            return outcome;
        }
        let found: i64 = tokio::time::timeout(
            deadline,
            sqlx::query_scalar("SELECT count(*) FROM monitor_coverage WHERE commit_id = $1")
                .bind(commit.id().as_slice())
                .fetch_one(&self.pool),
        )
        .await??;
        anyhow::ensure!(
            usize::try_from(found)? == commit.monitors.len(),
            "span publication timed out"
        );
        Ok(())
    }
}

impl PostgresStorage {
    async fn write_span(&self, commit: &BlockCommit) -> anyhow::Result<()> {
        commit.validate()?;
        let chain_id = pg_types::to_i64(commit.chain.id, "chain id")?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout = '30s'").execute(&mut *tx).await?;
        let leased: Option<Option<sqlx::types::Json<parseon_core::BlockRef>>> = sqlx::query_scalar(
            "SELECT published_boundary FROM chains WHERE chain_id = $1 AND enabled AND writer_epoch = $2 AND writer_until > clock_timestamp() FOR UPDATE"
        ).bind(chain_id).bind(commit.writer_epoch).fetch_optional(&mut *tx).await?;
        let previous =
            leased.ok_or_else(|| anyhow::anyhow!("writer lease expired for chain {chain_id}"))?;
        let next_boundary = commit
            .boundary
            .advances(previous.map(|item| item.0))?
            .then_some(sqlx::types::Json(commit.boundary));
        let mut ids = Vec::new();
        let mut generations = Vec::new();
        let mut cursors = Vec::new();
        for monitor in &commit.monitors {
            ids.push(pg_types::to_monitor_id(monitor.id)?);
            generations.push(monitor.generation);
            cursors.push(
                commit
                    .expected_cursor(monitor)
                    .map(|height| pg_types::to_i64(height, "expected cursor"))
                    .transpose()?,
            );
        }
        let block_number = pg_types::to_i64(commit.boundary.number, "block number")?;
        let commit_id = commit.id();
        let rows = sqlx::query_as::<_, monitor_repo::MonitorRecord>(
            "WITH expected AS (SELECT * FROM unnest($2::BIGINT[], $4::BIGINT[], $5::BIGINT[]) AS e(id, generation, cursor)),
                locked AS MATERIALIZED (
                    SELECT m.id FROM monitors m JOIN expected e ON m.id = e.id
                    WHERE m.chain_id = $3 AND m.enabled AND NOT m.completed
                      AND m.generation = e.generation AND m.cursor IS NOT DISTINCT FROM e.cursor
                    ORDER BY m.id FOR UPDATE OF m
                )
                UPDATE monitors m SET cursor = $1, cursor_hash = $6, last_commit_id = $7,
                    completed = COALESCE(m.end_block <= $1, FALSE), updated_at = NOW()
                FROM locked WHERE m.id = locked.id RETURNING m.*",
        )
        .bind(block_number).bind(&ids).bind(chain_id).bind(&generations).bind(&cursors)
        .bind(commit.boundary.hash.as_slice()).bind(commit_id.as_slice())
        .fetch_all(&mut *tx).await?;
        anyhow::ensure!(rows.len() == ids.len(), "stale monitor state at block {block_number}");
        sqlx::query("INSERT INTO monitor_coverage (monitor_id,generation,from_block,through_block,block_hash,parent_hash,commit_id,filter_rejections_tracked)
            SELECT id,generation,$3,$4,$5,$6,$7,true FROM unnest($1::BIGINT[], $2::BIGINT[]) AS e(id,generation)")
            .bind(&ids).bind(&generations).bind(pg_types::to_i64(commit.from_block, "start block")?).bind(block_number)
            .bind(commit.boundary.hash.as_slice()).bind(commit.boundary.parent_hash.as_slice()).bind(commit_id.as_slice())
            .execute(&mut *tx).await?;
        insert_results(&mut tx, rows, &commit.results).await?;
        if let Some(config) = self.outbox {
            for batch in parseon_core::ports::SinkBatch::from_commit(commit)? {
                crate::outbox::enqueue(&mut tx, config, &batch).await?;
            }
        }
        for chunk in commit.rejections.chunks(8192) {
            let mut rows = sqlx::QueryBuilder::<sqlx::Postgres>::new(
                "INSERT INTO filter_rejections (monitor_id,position,generation,block_hash,transaction_hash) ",
            );
            rows.push_values(chunk, |mut bind, row| {
                bind.push_bind(i64::try_from(row.monitor_id).expect("validated monitor ID"))
                    .push_bind(row.key().to_vec())
                    .push_bind(row.generation)
                    .push_bind(row.block_hash.as_slice())
                    .push_bind(row.transaction_hash.as_slice());
            });
            rows.build().execute(&mut *tx).await?;
        }
        for exception in &commit.exceptions {
            sqlx::query("INSERT INTO decode_exceptions (monitor_id, position, candidate) VALUES ($1, $2, $3)")
                .bind(pg_types::to_i64(exception.monitor_id, "monitor id")?)
                .bind(exception.position()).bind(sqlx::types::Json(exception)).execute(&mut *tx).await?;
        }
        let renewed = sqlx::query("UPDATE chains SET published_boundary = COALESCE($2, published_boundary),
            writer_until = clock_timestamp() + $4::bigint * interval '1 millisecond'
            WHERE chain_id = $1 AND enabled AND writer_epoch = $3 AND writer_until > clock_timestamp()")
            .bind(chain_id).bind(next_boundary).bind(commit.writer_epoch)
            .bind(parseon_core::ports::storage::WRITER_LEASE_MILLIS).execute(&mut *tx).await?;
        anyhow::ensure!(
            renewed.rows_affected() == 1,
            "writer lease expired during publication for chain {chain_id}"
        );
        if let Err(error) = tx.commit().await {
            let committed: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM monitor_coverage WHERE commit_id = $1")
                    .bind(commit_id.as_slice())
                    .fetch_one(&self.pool)
                    .await?;
            anyhow::ensure!(usize::try_from(committed)? == ids.len(), "{error}");
        }
        Ok(())
    }
}

async fn insert_results(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: Vec<monitor_repo::MonitorRecord>,
    results: &[DecodedResult],
) -> anyhow::Result<()> {
    let rows = rows
        .into_iter()
        .map(|row| Ok((pg_types::from_monitor_id(row.id)?, row)))
        .collect::<anyhow::Result<HashMap<_, _>>>()?;

    let mut activity = HashMap::new();
    let (mut calls, mut events) = (HashMap::new(), HashMap::new());
    for result in results {
        match result {
            DecodedResult::AddressActivity(a) => {
                let row = rows
                    .get(&a.monitor_id)
                    .ok_or_else(|| anyhow::anyhow!("unknown activity monitor"))?;
                anyhow::ensure!(
                    row.kind == "address_activity",
                    "activity result references another monitor kind"
                );
                activity.entry((row.id, row.generation)).or_insert_with(Vec::new).push(a);
            }
            DecodedResult::Call(call) => {
                let row = rows
                    .get(&call.monitor_id)
                    .ok_or_else(|| anyhow::anyhow!("monitor {} was not locked", call.monitor_id))?;
                anyhow::ensure!(row.kind == "call", "call result references event monitor");
                calls.entry(call.monitor_id).or_insert_with(Vec::new).push(CallResultInput {
                    block_hash: call.block_hash,
                    transaction_index: call.transaction_index,
                    source_address: call.from,
                    generation: row.generation,
                    tx_hash: call.transaction_hash,
                    block_number: call.block_number,
                    params: &call.params,
                });
            }
            DecodedResult::Event(event) => {
                let row = rows.get(&event.monitor_id).ok_or_else(|| {
                    anyhow::anyhow!("monitor {} was not locked", event.monitor_id)
                })?;
                anyhow::ensure!(row.kind == "event", "event result references call monitor");
                events.entry(event.monitor_id).or_insert_with(Vec::new).push(EventResultInput {
                    block_hash: event.block_hash,
                    transaction_index: event.transaction_index,
                    source_address: event.emitter,
                    generation: row.generation,
                    tx_hash: event.transaction_hash,
                    log_index: event.log_index,
                    block_number: event.block_number,
                    params: &event.params,
                });
            }
        }
    }

    for ((id, generation), inputs) in activity {
        dyn_table::insert_activity(tx, id, generation, &inputs).await?;
    }
    for (id, inputs) in calls {
        let row = rows.get(&id).ok_or_else(|| anyhow::anyhow!("monitor {id} was not locked"))?;
        dyn_table::insert_calls(tx, row.id, &row.param_schema.0, &inputs).await?;
    }
    for (id, inputs) in events {
        let row = rows.get(&id).ok_or_else(|| anyhow::anyhow!("monitor {id} was not locked"))?;
        dyn_table::insert_events(tx, row.id, &row.param_schema.0, &inputs).await?;
    }

    Ok(())
}

#[async_trait]
impl ChainRepository for PostgresStorage {
    async fn suspend_chain(
        &self,
        conflict: parseon_core::CheckpointMismatch,
        fence: parseon_core::ports::SuspensionFence<'_>,
    ) -> anyhow::Result<bool> {
        use parseon_core::ports::SuspensionFence;
        let (endpoint, owner, epoch) = match fence {
            SuspensionFence::Endpoint(url) => (Some(url.as_str()), None, None),
            SuspensionFence::Writer { owner, epoch } => (None, Some(owner), Some(epoch)),
        };
        Ok(sqlx::query("UPDATE chains SET enabled = false, suspended = true, last_conflict = $2, writer_until = clock_timestamp(), updated_at = NOW()
            WHERE chain_id = $1 AND enabled AND (rpc_url = $3 OR (writer_owner = $4 AND writer_epoch = $5 AND writer_until > clock_timestamp()))")
            .bind(pg_types::to_i64(conflict.chain.id, "chain id")?)
            .bind(sqlx::types::Json(conflict)).bind(endpoint).bind(owner).bind(epoch)
            .execute(&self.pool).await?.rows_affected() == 1)
    }

    async fn check_ready(&self) -> anyhow::Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    async fn list_registered_chains(&self) -> anyhow::Result<Vec<RegisteredChain>> {
        chain_repo::list(&self.pool)
            .await?
            .iter()
            .map(chain_repo::ChainRecord::registered)
            .collect()
    }

    async fn create_chain(&self, input: NewChain) -> anyhow::Result<CoreChainRecord> {
        Self::chain_record(
            &chain_repo::create(
                &self.pool,
                input.chain,
                &input.rpc_url,
                input.enabled,
                input.anchor,
            )
            .await?,
        )
    }

    async fn list_chains(&self) -> anyhow::Result<Vec<CoreChainRecord>> {
        chain_repo::list(&self.pool).await?.iter().map(Self::chain_record).collect()
    }

    async fn get_chain(&self, chain: Chain) -> anyhow::Result<CoreChainRecord> {
        Self::chain_record(&chain_repo::get(&self.pool, chain.id).await?)
    }

    async fn update_chain(
        &self,
        chain: Chain,
        update: ChainUpdate,
    ) -> anyhow::Result<CoreChainRecord> {
        Self::chain_record(
            &chain_repo::update(
                &self.pool,
                chain.id,
                update.rpc_url.as_ref(),
                update.enabled,
                update.anchor,
                update.observed_conflict,
                &update.observed_url,
            )
            .await?,
        )
    }

    async fn delete_chain(&self, chain: Chain) -> anyhow::Result<()> {
        chain_repo::delete(&self.pool, chain.id).await
    }
}

#[async_trait]
impl MonitorRepository for PostgresStorage {
    async fn deletion_impact(&self, target: DeletionTarget) -> anyhow::Result<DeletionImpact> {
        use parseon_core::ports::storage::RegistryError;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await?;
        let ids: Vec<i64> = match target {
            DeletionTarget::Chain(chain) => {
                let id = pg_types::to_i64(chain.id, "chain id")?;
                sqlx::query("SELECT chain_id FROM chains WHERE chain_id=$1 FOR KEY SHARE")
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or(RegistryError::NotFound("chain"))?;
                sqlx::query_scalar(
                    "SELECT id FROM monitors WHERE chain_id=$1 ORDER BY id FOR KEY SHARE",
                )
                .bind(id)
                .fetch_all(&mut *tx)
                .await?
            }
            DeletionTarget::Monitor(id) => {
                let id = pg_types::to_monitor_id(id)?;
                let ids = monitor_repo::revision_ids(&mut tx, id).await?;
                anyhow::ensure!(ids.contains(&id), RegistryError::NotFound("monitor"));
                ids
            }
        };
        let mut impact = DeletionImpact { monitors: u64::try_from(ids.len())?, result_rows: 0 };
        for id in ids {
            impact.result_rows += dyn_table::count_results(&mut tx, id).await?;
        }
        tx.commit().await?;
        Ok(impact)
    }

    async fn published_revision(&self, id: MonitorId) -> anyhow::Result<Option<MonitorId>> {
        sqlx::query_scalar("SELECT active_id FROM monitor_publications WHERE monitor_id=$1")
            .bind(pg_types::to_monitor_id(id)?)
            .fetch_optional(&self.pool)
            .await?
            .map(pg_types::from_monitor_id)
            .transpose()
    }

    async fn promote_rebuild(
        &self,
        logical_id: MonitorId,
        source: &CoreMonitorRecord,
        shadow: &CoreMonitorRecord,
    ) -> anyhow::Result<()> {
        use parseon_core::ports::storage::RegistryError;
        let mut tx = self.pool.begin().await?;
        let root = pg_types::to_monitor_id(logical_id)?;
        let current = pg_types::to_monitor_id(source.id)?;
        let next = pg_types::to_monitor_id(shadow.id)?;
        let through = source.cursor.map(|n| pg_types::to_i64(n, "cursor")).transpose()?;
        let active = monitor_repo::lock_publication(&mut tx, root).await?;
        anyhow::ensure!(
            active.unwrap_or(root) == current,
            RegistryError::Conflict("source revision changed during verification")
        );
        let frozen = sqlx::query("UPDATE monitors SET enabled=false WHERE id=$1 AND cursor=$2 AND generation=$3 AND (NOT enabled OR completed) AND cursor_hash IS NOT DISTINCT FROM $4")
            .bind(current).bind(through).bind(source.generation).bind(source.cursor_hash.as_ref().map(parseon_core::B256::as_slice)).execute(&mut *tx).await?;
        let promoted = sqlx::query(
            "UPDATE monitors SET enabled=$4, completed=$5, end_block=$6,
                definition=jsonb_set(definition,'{published}','true'), updated_at=now()
                WHERE id=$1 AND completed AND cursor=$2 AND generation=$3 AND cursor_hash=$7",
        )
        .bind(next)
        .bind(through)
        .bind(shadow.generation)
        .bind(source.enabled)
        .bind(source.completed)
        .bind(source.end_block.map(|n| pg_types::to_i64(n, "end block")).transpose()?)
        .bind(shadow.cursor_hash.as_ref().map(parseon_core::B256::as_slice))
        .execute(&mut *tx)
        .await?;
        anyhow::ensure!(
            frozen.rows_affected() == 1 && promoted.rows_affected() == 1,
            RegistryError::Conflict("monitor changed during verification")
        );
        sqlx::query("INSERT INTO monitor_publications (monitor_id,active_id) VALUES ($1,$2) ON CONFLICT (monitor_id) DO UPDATE SET active_id=$2,published_at=now()")
            .bind(root).bind(next).execute(&mut *tx).await?;
        if let Some(config) = self.outbox {
            let change =
                parseon_core::ports::SinkBatch::revision_changed(logical_id, source, shadow)?;
            crate::outbox::enqueue(&mut tx, config, &change).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn coverage(
        &self,
        id: MonitorId,
        after: Option<u64>,
        limit: u16,
    ) -> anyhow::Result<Vec<parseon_core::ports::storage::CoverageSpan>> {
        let after = after.map_or(-1, |value| i64::try_from(value).unwrap_or(i64::MAX));
        let rows: Vec<(i64,i64,Vec<u8>,Vec<u8>,i64,Vec<u8>,bool)> = sqlx::query_as(
            "SELECT from_block,through_block,block_hash,parent_hash,generation,commit_id,filter_rejections_tracked FROM monitor_coverage WHERE monitor_id=$1 AND through_block>$2 ORDER BY through_block LIMIT $3")
            .bind(pg_types::to_monitor_id(id)?).bind(after).bind(i64::from(limit)).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(
                |(
                    from,
                    through,
                    hash,
                    parent,
                    generation,
                    commit_id,
                    filter_rejections_tracked,
                )| {
                    Ok(parseon_core::ports::storage::CoverageSpan {
                        filter_rejections_tracked,
                        from_block: u64::try_from(from)?,
                        through_block: u64::try_from(through)?,
                        block_hash: parseon_core::B256::try_from(hash.as_slice())?,
                        parent_hash: parseon_core::B256::try_from(parent.as_slice())?,
                        generation,
                        commit_id: parseon_core::B256::try_from(commit_id.as_slice())?,
                    })
                },
            )
            .collect()
    }

    async fn rejections(
        &self,
        id: MonitorId,
        after: Option<[u8; 25]>,
        limit: u16,
    ) -> anyhow::Result<Vec<parseon_core::exception::FilterRejection>> {
        let rows: Vec<(Vec<u8>,i64,Vec<u8>,Vec<u8>)> = sqlx::query_as(
            "SELECT position,generation,block_hash,transaction_hash FROM filter_rejections WHERE monitor_id=$1 AND position>$2 ORDER BY position LIMIT $3")
            .bind(pg_types::to_monitor_id(id)?).bind(after.as_slice().as_flattened()).bind(i64::from(limit)).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|(key, generation, block, tx)| {
                parseon_core::exception::FilterRejection::from_key(
                    id.get(),
                    generation,
                    parseon_core::B256::try_from(block.as_slice())?,
                    parseon_core::B256::try_from(tx.as_slice())?,
                    &key,
                )
            })
            .collect()
    }

    async fn exceptions(
        &self,
        id: MonitorId,
        after: &str,
        limit: u16,
    ) -> anyhow::Result<(u64, Vec<parseon_core::exception::DecodeException>)> {
        let id = pg_types::to_monitor_id(id)?;
        let total: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM decode_exceptions WHERE monitor_id = $1")
                .bind(id)
                .fetch_one(&self.pool)
                .await?;
        let rows: Vec<sqlx::types::Json<parseon_core::exception::DecodeException>> =
            sqlx::query_scalar("SELECT candidate FROM decode_exceptions WHERE monitor_id = $1 AND position > $2 ORDER BY position LIMIT $3")
                .bind(id).bind(after).bind(i64::from(limit)).fetch_all(&self.pool).await?;
        Ok((u64::try_from(total)?, rows.into_iter().map(|row| row.0).collect()))
    }

    async fn get_manifest(&self, name: &str) -> anyhow::Result<Option<CoreMonitorRecord>> {
        sqlx::query_as::<_, monitor_repo::MonitorRecord>(monitor_repo::MANIFEST_QUERY)
            .bind(name)
            .fetch_optional(&self.pool)
            .await?
            .map(Self::monitor_record)
            .transpose()
    }

    async fn count_monitors(&self) -> anyhow::Result<usize> {
        monitor_repo::count(&self.pool).await
    }

    async fn create_monitor(&self, monitor: NewMonitor) -> anyhow::Result<CoreMonitorRecord> {
        Self::monitor_record(monitor_repo::create_prepared(&self.pool, &monitor).await?)
    }

    async fn list_monitors(&self, chain: Option<Chain>) -> anyhow::Result<Vec<CoreMonitorRecord>> {
        monitor_repo::list(&self.pool, chain.map(|chain| chain.id))
            .await?
            .into_iter()
            .map(Self::monitor_record)
            .collect()
    }

    async fn get_monitor(&self, id: MonitorId) -> anyhow::Result<CoreMonitorRecord> {
        Self::monitor_record(monitor_repo::get(&self.pool, id).await?)
    }

    async fn set_monitor_enabled(
        &self,
        id: MonitorId,
        enabled: bool,
    ) -> anyhow::Result<CoreMonitorRecord> {
        Self::monitor_record(monitor_repo::set_enabled(&self.pool, id, enabled).await?)
    }

    async fn delete_monitor(&self, id: MonitorId) -> anyhow::Result<()> {
        monitor_repo::delete(&self.pool, id).await
    }
}

#[async_trait]
impl ResultRepository for PostgresStorage {
    async fn result_token_key(&self) -> anyhow::Result<Vec<u8>> {
        Ok(sqlx::query_scalar("SELECT secret FROM result_pagination_key WHERE singleton")
            .fetch_one(&self.pool)
            .await?)
    }

    async fn query_results(
        &self,
        monitor: &CoreMonitorRecord,
        query: ResultQuery,
    ) -> anyhow::Result<Vec<ResultRecord>> {
        let (kind, params) = match &monitor.target {
            Target::AddressActivity(_) => ("address_activity", &[][..]),
            Target::Call(target) => ("call", target.inputs.as_slice()),
            Target::Event(target) => ("event", target.params.as_slice()),
        };
        let schema = params
            .iter()
            .map(|param| monitor_repo::StoredParam {
                name: param.name.clone(),
                sol_type: param.sol_type(),
                indexed: param.indexed,
            })
            .collect::<Vec<_>>();
        dyn_table::query_results(
            &self.pool,
            pg_types::to_monitor_id(monitor.id)?,
            kind,
            &schema,
            query,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use alloy::primitives::Address;
    use sqlx::postgres::PgPoolOptions;

    use super::*;
    use parseon_core::filter::Filter;
    use parseon_core::monitor::Monitor;

    fn monitor(chain_id: u64) -> Monitor {
        Monitor {
            activation: parseon_core::monitor::Activation::default(),
            delivery: parseon_core::monitor::DeliveryRoute::Original,
            id: MonitorId::new(1).unwrap(),
            chain: Chain::new(chain_id),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [0; 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: 0,
            end_block: None,
            decode_policy: parseon_core::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        }
    }

    #[tokio::test]
    async fn rejects_cross_chain_commits_before_database_access() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://postgres:postgres@localhost/parseon")
            .unwrap();
        let storage = PostgresStorage::new(pool);
        let commit = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain: Chain::new(1),
            from_block: 10,
            writer_epoch: 1,
            boundary: parseon_core::BlockRef {
                chain: Chain::new(1),
                number: 10,
                hash: parseon_core::B256::ZERO,
                parent_hash: parseon_core::B256::ZERO,
            },
            monitors: vec![Arc::new(monitor(2))],
            results: Vec::new(),
        };
        let error = storage.commit_block(&commit).await.unwrap_err();
        assert!(error.to_string().contains("cross-chain monitor set rejected"));
    }
    #[sqlx::test(migrations = "./src/migrations")]
    #[ignore = "requires DATABASE_URL with permission to create a test database"]
    async fn fenced_span_commits(pool: PgPool) {
        let storage = PostgresStorage::new(pool.clone());
        let chain = Chain::new(1);
        let definition = monitor(chain.id);
        let anchor = parseon_core::ChainAnchor {
            genesis_hash: parseon_core::B256::ZERO,
            checkpoint_number: 0,
            checkpoint_hash: parseon_core::B256::ZERO,
        };
        storage
            .create_chain(NewChain {
                chain,
                anchor,
                rpc_url: "http://localhost:9000".parse().unwrap(),
                enabled: true,
            })
            .await
            .unwrap();
        let row = storage
            .create_monitor(NewMonitor {
                definition: parseon_core::ports::storage::DefinitionMetadata::new(
                    "function f()".into(),
                    None,
                ),
                decode_policy: parseon_core::monitor::DecodePolicy::Quarantine,
                chain,
                target: definition.target.as_ref().clone(),
                start_block: 10,
                end_block: None,
                filter: None,
            })
            .await
            .unwrap();
        let mut commit = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain,
            from_block: 10,
            boundary: parseon_core::BlockRef {
                chain,
                number: 12,
                hash: parseon_core::B256::repeat_byte(12),
                parent_hash: parseon_core::B256::repeat_byte(11),
            },
            writer_epoch: storage.acquire_writer(chain, "first", None).await.unwrap().unwrap(),
            monitors: storage
                .load_monitors(chain)
                .await
                .unwrap()
                .into_iter()
                .map(Arc::new)
                .collect(),
            results: Vec::new(),
        };
        assert_eq!(storage.acquire_writer(chain, "second", None).await.unwrap(), None);
        let old_url = storage.get_chain(chain).await.unwrap().rpc_url;
        let new_url: parseon_core::Url = "http://localhost:9001".parse().unwrap();
        let rotation = ChainUpdate {
            observed_url: old_url.clone(),
            observed_conflict: None,
            anchor: None,
            rpc_url: Some(new_url.clone()),
            enabled: None,
        };
        storage.update_chain(chain, rotation.clone()).await.unwrap();
        assert!(storage.update_chain(chain, rotation).await.is_err());
        assert_eq!(storage.acquire_writer(chain, "first", Some(&old_url)).await.unwrap(), None);
        let epoch = storage.acquire_writer(chain, "second", Some(&new_url)).await.unwrap().unwrap();
        assert!(epoch > commit.writer_epoch);
        assert!(storage.commit_block(&commit).await.is_err());
        commit.writer_epoch = epoch;
        storage.set_monitor_enabled(row.id, false).await.unwrap();
        assert!(storage.load_monitors(chain).await.unwrap().is_empty());
        assert!(storage.commit_block(&commit).await.is_err());
        storage.set_monitor_enabled(row.id, true).await.unwrap();
        assert!(storage.commit_block(&commit).await.is_err());
        commit.monitors =
            storage.load_monitors(chain).await.unwrap().into_iter().map(Arc::new).collect();
        let error = parseon_core::exception::DecodeException {
            monitor_id: row.id.get(),
            generation: commit.monitors[0].generation,
            block_number: 11,
            block_hash: parseon_core::B256::repeat_byte(11),
            transaction_index: 3,
            transaction_hash: parseon_core::B256::repeat_byte(8),
            decoder_version: "test".into(),
            reason: "malformed".into(),
            raw: parseon_core::exception::RawCandidate::Call {
                from: Address::ZERO,
                to: Address::ZERO,
                input: vec![0; 4].into(),
            },
        };
        commit.exceptions.push(error);
        storage.commit_block(&commit).await.unwrap();
        let (count, failures) = storage.exceptions(row.id, "", 10).await.unwrap();
        assert_eq!(count, 1);
        assert!(failures[0].replay(&row).unwrap()["matched"].as_bool().unwrap());
        assert!(
            storage.exceptions(row.id, &failures[0].position(), 10).await.unwrap().1.is_empty()
        );
        assert!(storage.commit_block(&commit).await.is_err());
        let current = storage.load_monitors(chain).await.unwrap().remove(0);
        assert_eq!(current.cursor.0, Some(12));
        assert_eq!(current.cursor_hash, Some(commit.boundary.hash));
        assert_eq!(storage.published_boundary(chain).await.unwrap(), Some(commit.boundary));
    }
}

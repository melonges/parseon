use parseon_core::ports::storage::RegistryError;
use std::collections::HashMap;
use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use mongodb::bson::{self, Binary, Bson, Document, doc};
use mongodb::error::ErrorKind;
use mongodb::options::{IndexOptions, ReturnDocument};
use mongodb::{Client, ClientSession, Collection, Database, IndexModel};
use serde::{Deserialize, Serialize};

use parseon_core::abi::{AbiParam, parse_abi_type};
use parseon_core::commands::ResultQuery;
use parseon_core::filter::{Filter, FilterDefinition, FilterExpression};
use parseon_core::monitor::{CompiledDescriptor, DescriptorCache, Monitor};
use parseon_core::ports::{
    BlockCommit, ChainRecord, ChainRepository, ChainUpdate, DeletionImpact, DeletionTarget,
    IndexStorage, MonitorRecord, MonitorRepository, NewChain, NewMonitor, RegisteredChain,
    ResultRecord, ResultRepository,
};
use parseon_core::{
    Address, B256, CallTarget, Chain, Cursor, DecodedResult, DecodedValue, EventTarget, MonitorId,
    Selector, Target, TxHash, Url,
};

type AppResult<T> = anyhow::Result<T>;

const LEGACY_MONITOR_TARGET_INDEX: &str = "monitors_target";
const MONITOR_TARGET_LOOKUP_INDEX: &str = "monitors_target_lookup";
const NAMESPACE_NOT_FOUND: i32 = 26;
const INDEX_NOT_FOUND: i32 = 27;

#[derive(Clone)]
pub struct MongoStorage {
    client: Client,
    pub(crate) database: Database,
    descriptors: DescriptorCache,
    outbox: Option<parseon_core::ports::sink::OutboxConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChainDocument {
    #[serde(default)]
    suspended: bool,
    last_conflict: Option<parseon_core::CheckpointMismatch>,
    anchor: Option<parseon_core::ChainAnchor>,
    chain_id: i64,
    rpc_url: String,
    enabled: bool,
    created_at: bson::DateTime,
    updated_at: bson::DateTime,
    #[serde(default)]
    monitor_revision: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredParam {
    name: String,
    sol_type: String,
    #[serde(default)]
    indexed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MonitorDocument {
    #[serde(skip_serializing_if = "Option::is_none")]
    active_id: Option<i64>,
    #[serde(default)]
    decode_policy: parseon_core::monitor::DecodePolicy,
    definition: Option<parseon_core::ports::storage::DefinitionMetadata>,
    id: i64,
    chain_id: i64,
    address: String,
    kind: String,
    signature_hash: Option<String>,
    param_schema: Vec<StoredParam>,
    start_block: i64,
    end_block: Option<i64>,
    #[serde(default)]
    generation: i64,
    cursor_hash: Option<String>,
    cursor: Option<i64>,
    completed: bool,
    enabled: bool,
    filter_ast: Option<FilterExpression>,
    filter_version: Option<i16>,
    created_at: bson::DateTime,
    updated_at: bson::DateTime,
}

impl TryFrom<NewMonitor> for MonitorDocument {
    type Error = anyhow::Error;
    fn try_from(input: NewMonitor) -> AppResult<Self> {
        let (address, kind, signature_hash, params) = match &input.target {
            Target::AddressActivity(address) => {
                (format!("{address:#x}"), "address_activity", None, &[][..])
            }
            Target::Call(target) => (
                format!("{:#x}", target.address),
                "call",
                Some(format!("{:#x}", target.selector)),
                target.inputs.as_slice(),
            ),
            Target::Event(target) => (
                format!("{:#x}", target.address),
                "event",
                Some(format!("{:#x}", target.topic0)),
                target.params.as_slice(),
            ),
        };
        let now = bson::DateTime::now();
        let initial_generation = input.definition.initial_generation()?;
        Ok(Self {
            active_id: None,
            definition: Some(input.definition),
            id: 1,
            chain_id: to_i64(input.chain.id, "chain id")?,
            address,
            kind: kind.into(),
            signature_hash,
            param_schema: params
                .iter()
                .map(|param| StoredParam {
                    name: param.name.clone(),
                    sol_type: param.sol_type(),
                    indexed: param.indexed,
                })
                .collect(),
            start_block: to_i64(input.start_block, "start block")?,
            end_block: input.end_block.map(|value| to_i64(value, "end block")).transpose()?,
            cursor: None,
            decode_policy: input.decode_policy,
            generation: initial_generation,
            cursor_hash: None,
            completed: false,
            enabled: true,
            filter_version: input.filter.as_ref().map(|filter| filter.version),
            filter_ast: input.filter.map(|filter| filter.expression),
            created_at: now,
            updated_at: now,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResultDocument {
    #[serde(skip_serializing_if = "Option::is_none")]
    activity: Option<parseon_core::activity::AddressActivity>,
    numeric_keys: Document,
    block_hash: Option<String>,
    transaction_index: i64,
    generation: Option<i64>,
    source_address: Option<String>,
    chain_id: i64,
    monitor_id: i64,
    kind: String,
    tx_hash: String,
    log_index: Option<i64>,
    block_number: i64,
    params: Document,
}

impl MongoStorage {
    pub async fn connect(storage_url: &Url, database: &str) -> AppResult<Self> {
        anyhow::ensure!(!database.is_empty(), "storage database must not be empty");
        let client = Client::with_uri_str(storage_url.as_str()).await?;
        let hello = client.database("admin").run_command(doc! { "hello": 1 }).await?;
        anyhow::ensure!(
            supports_transactions(&hello),
            "MongoDB storage requires a replica set or sharded deployment"
        );
        let storage = Self {
            database: client.database(database),
            client,
            outbox: None,
            descriptors: DescriptorCache::default(),
        };
        storage.migrate().await?;
        storage.create_indexes().await?;
        tracing::info!(database, "MongoDB storage initialized");
        Ok(storage)
    }

    #[must_use]
    pub fn with_outbox(mut self, config: parseon_core::ports::sink::OutboxConfig) -> Self {
        self.outbox = Some(config);
        self
    }

    fn chains(&self) -> Collection<ChainDocument> {
        self.database.collection("chains")
    }

    fn monitors(&self) -> Collection<MonitorDocument> {
        self.database.collection("monitors")
    }

    fn results(&self) -> Collection<ResultDocument> {
        self.database.collection("results")
    }

    fn counters(&self) -> Collection<Document> {
        self.database.collection("counters")
    }

    async fn migrate(&self) -> AppResult<()> {
        let config = self.database.collection::<Document>("parseon_metadata");
        let row = config.find_one(doc! {"_id":"schema"}).await?;
        let version = row.as_ref().map(|row| row.get_i32("version")).transpose()?.unwrap_or(0);
        anyhow::ensure!(version <= 2, "unsupported MongoDB schema version {version}");
        if version == 0 {
            self.results()
                .update_many(
                    doc! {"transaction_index":{"$exists":false}},
                    doc! {"$set":{"transaction_index":-1_i64}},
                )
                .await?;
            config
                .update_one(doc! {"_id":"schema"}, doc! {"$max":{"version":1}})
                .upsert(true)
                .await?;
        }
        if version < 2 {
            crate::numeric::migrate(&self.database).await?;
            config
                .update_one(doc! {"_id":"schema"}, doc! {"$max":{"version":2}})
                .upsert(true)
                .await?;
        }
        let secret =
            uuid::Uuid::new_v4().simple().to_string() + &uuid::Uuid::new_v4().simple().to_string();
        config
            .update_one(
                doc! {"_id":"result_pagination_key"},
                doc! {"$setOnInsert":{"secret":secret}},
            )
            .upsert(true)
            .await?;
        Ok(())
    }

    async fn create_indexes(&self) -> AppResult<()> {
        self.drop_legacy_monitor_target_index().await?;
        for (collection, index) in indexes() {
            self.database.collection::<Document>(collection).create_index(index).await?;
        }
        Ok(())
    }

    async fn drop_legacy_monitor_target_index(&self) -> AppResult<()> {
        match self
            .database
            .collection::<Document>("monitors")
            .drop_index(LEGACY_MONITOR_TARGET_INDEX)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if missing_index(&error) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) async fn transaction<T>(
        &self,
        mut operation: impl for<'a> FnMut(
            &'a mut ClientSession,
        ) -> futures_util::future::BoxFuture<'a, AppResult<T>>,
    ) -> AppResult<T> {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut session = self.client.start_session().await?;
            'transaction: loop {
                session.start_transaction().await?;
                let value = match operation(&mut session).await {
                    Ok(value) => value,
                    Err(error) => {
                        drop(session.abort_transaction().await);
                        if transient(&error) {
                            continue;
                        }
                        return Err(error);
                    }
                };
                loop {
                    match session.commit_transaction().await {
                        Ok(()) => return Ok(value),
                        Err(error) if error.contains_label("UnknownTransactionCommitResult") => {}
                        Err(error) if error.contains_label("TransientTransactionError") => {
                            drop(session.abort_transaction().await);
                            continue 'transaction;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    fn target(row: &MonitorDocument) -> AppResult<Target> {
        let address = Address::from_str(&row.address)?;
        let params = row
            .param_schema
            .iter()
            .map(|param| {
                Ok(AbiParam::new(param.name.clone(), parse_abi_type(&param.sol_type)?)?
                    .with_indexed(param.indexed))
            })
            .collect::<AppResult<Vec<_>>>()?;
        match row.kind.as_str() {
            "address_activity" => Ok(Target::AddressActivity(address)),
            "call" => Ok(Target::Call(CallTarget {
                address,
                selector: Selector::from_str(row.signature_hash.as_deref().unwrap_or_default())?,
                inputs: params,
            })),
            "event" => Ok(Target::Event(EventTarget {
                address,
                topic0: B256::from_str(row.signature_hash.as_deref().unwrap_or_default())?,
                params,
            })),
            kind => anyhow::bail!("invalid monitor kind {kind}"),
        }
    }

    fn compile_descriptor(row: &MonitorDocument) -> AppResult<CompiledDescriptor> {
        let target = Self::target(row)?;
        let filter = match (row.filter_ast.as_ref(), row.filter_version) {
            (None, None) => Filter::All,
            (Some(expression), Some(version)) => {
                FilterDefinition { version, expression: expression.clone() }.compile(&target)?
            }
            _ => anyhow::bail!("monitor {} has incomplete filter state", row.id),
        };
        Ok(CompiledDescriptor { target: target.into(), filter: filter.into() })
    }

    fn monitor(row: &MonitorDocument, cached: Option<CompiledDescriptor>) -> AppResult<Monitor> {
        let CompiledDescriptor { target, filter } = match cached {
            Some(descriptor) => descriptor,
            None => Self::compile_descriptor(row)?,
        };
        Ok(Monitor {
            activation: row.definition.as_ref().map_or_else(Default::default, |d| d.activation),
            delivery: parseon_core::ports::storage::DefinitionMetadata::delivery(
                row.definition.as_ref(),
            )?,
            id: MonitorId::new(from_i64(row.id, "monitor id")?)?,
            chain: Chain::new(from_i64(row.chain_id, "chain id")?),
            target,
            start_block: from_i64(row.start_block, "start block")?,
            end_block: row.end_block.map(|value| from_i64(value, "end block")).transpose()?,
            decode_policy: row.decode_policy,
            generation: row.generation,
            cursor_hash: row.cursor_hash.as_deref().map(B256::from_str).transpose()?,
            cursor: Cursor(row.cursor.map(|value| from_i64(value, "cursor")).transpose()?),
            completed: row.completed,
            enabled: row.enabled,
            filter,
        })
    }

    fn chain_record(row: &ChainDocument) -> AppResult<ChainRecord> {
        Ok(ChainRecord {
            suspended: row.suspended,
            last_conflict: row.last_conflict,
            anchor: row.anchor,
            chain: Chain::new(from_i64(row.chain_id, "chain id")?),
            rpc_url: row.rpc_url.parse()?,
            enabled: row.enabled,
            created_at: chrono(row.created_at)?,
            updated_at: chrono(row.updated_at)?,
        })
    }

    fn monitor_record(mut row: MonitorDocument) -> AppResult<MonitorRecord> {
        let filter = match (row.filter_ast.take(), row.filter_version) {
            (None, None) => None,
            (Some(expression), Some(version)) => Some(FilterDefinition { version, expression }),
            _ => anyhow::bail!("monitor {} has incomplete filter state", row.id),
        };
        Ok(MonitorRecord {
            active_revision: row
                .active_id
                .map(|id| MonitorId::new(u64::try_from(id)?).map_err(anyhow::Error::from))
                .transpose()?,
            id: MonitorId::new(from_i64(row.id, "monitor id")?)?,
            chain: Chain::new(from_i64(row.chain_id, "chain id")?),
            target: Self::target(&row)?,
            start_block: from_i64(row.start_block, "start block")?,
            end_block: row.end_block.map(|value| from_i64(value, "end block")).transpose()?,
            decode_policy: row.decode_policy,
            generation: row.generation,
            cursor_hash: row.cursor_hash.as_deref().map(B256::from_str).transpose()?,
            cursor: row.cursor.map(|value| from_i64(value, "cursor")).transpose()?,
            completed: row.completed,
            enabled: row.enabled,
            filter,
            created_at: chrono(row.created_at)?,
            updated_at: chrono(row.updated_at)?,
            definition: row.definition,
        })
    }
}

fn disposition_documents(
    commit: &BlockCommit,
    chain_id: i64,
) -> AppResult<[(&'static str, Vec<Document>); 2]> {
    let exception_docs = commit.exceptions.iter().map(|exception| -> AppResult<_> {
            Ok(doc! { "chain_id": chain_id, "monitor_id": to_i64(exception.monitor_id, "monitor id")?,
                "position": exception.position(), "candidate": bson::to_document(exception)? })
        }).collect::<AppResult<Vec<_>>>()?;
    let rejection_docs = commit
        .rejections
        .iter()
        .map(|r| -> AppResult<_> {
            Ok(doc! {"chain_id":chain_id, "monitor_id":to_i64(r.monitor_id,"monitor id")?,
            "position": binary(r.key()),"generation":r.generation,
            "block_hash":binary(r.block_hash), "transaction_hash":binary(r.transaction_hash)})
        })
        .collect::<AppResult<Vec<_>>>()?;
    Ok([("decode_exceptions", exception_docs), ("filter_rejections", rejection_docs)])
}

fn monitor_checks(
    commit: &BlockCommit,
    chain_id: i64,
    block_number: i64,
    hash: &str,
    commit_id: &str,
) -> AppResult<(Vec<Document>, Vec<Document>)> {
    let mut coverage_rows = Vec::new();
    let from = to_i64(commit.from_block, "start block")?;
    let mut checks = Vec::new();
    for monitor in &commit.monitors {
        let id = to_i64(monitor.id.get(), "monitor id")?;
        coverage_rows.push(doc! { "chain_id": chain_id, "monitor_id": id, "from_block": from, "through_block": block_number, "filter_rejections_tracked": true,
                "generation": monitor.generation, "block_hash": hash, "parent_hash": format!("{:#x}", commit.boundary.parent_hash), "commit_id": commit_id });
        let cursor = commit
            .expected_cursor(monitor)
            .map(|height| to_i64(height, "expected cursor"))
            .transpose()?;
        checks.push(doc! { "id": id, "cursor": cursor,
        "$expr": { "$eq": [{ "$ifNull": ["$generation", 0_i64] }, monitor.generation] } });
    }
    Ok((coverage_rows, checks))
}

async fn renew_writer(
    chains: &Collection<ChainDocument>,
    session: &mut ClientSession,
    chain_id: i64,
    epoch: i64,
    boundary: parseon_core::BlockRef,
) -> AppResult<()> {
    let chain_rows = chains.clone_with_type::<Document>();
    let previous = chain_rows
        .find_one(doc! {"chain_id": chain_id})
        .projection(doc! {"published_boundary": 1})
        .session(&mut *session)
        .await?
        .ok_or(RegistryError::NotFound("chain"))?;
    let previous = previous.get("published_boundary").cloned().map(bson::from_bson).transpose()?;
    let mut fields = doc! { "writer_until": { "$add": ["$$NOW", parseon_core::ports::storage::WRITER_LEASE_MILLIS] } };
    if boundary.advances(previous)? {
        fields.insert("published_boundary", doc! { "$literal": bson::to_bson(&boundary)? });
    }
    let lease = chains
        .update_one(
            doc! { "chain_id": chain_id, "enabled": true, "writer_epoch": epoch,
            "$expr": { "$gt": ["$writer_until", "$$NOW"] } },
            vec![doc! { "$set": fields }],
        )
        .session(&mut *session)
        .await?;
    anyhow::ensure!(lease.matched_count == 1, "writer lease expired for chain {chain_id}");
    Ok(())
}

#[async_trait]
impl IndexStorage for MongoStorage {
    async fn published_boundary(&self, chain: Chain) -> AppResult<Option<parseon_core::BlockRef>> {
        let row = self
            .database
            .collection::<Document>("chains")
            .find_one(doc! {"chain_id": to_i64(chain.id, "chain id")?})
            .projection(doc! {"published_boundary": 1})
            .await?
            .ok_or(RegistryError::NotFound("chain"))?;
        row.get("published_boundary").cloned().map(bson::from_bson).transpose().map_err(Into::into)
    }

    async fn acquire_writer(
        &self,
        chain: Chain,
        owner: &str,
        endpoint: Option<&Url>,
    ) -> AppResult<Option<i64>> {
        let expired = doc! { "$lte": [{ "$ifNull": ["$writer_until", bson::DateTime::from_millis(0)] }, "$$NOW"] };
        let mut filter = doc! { "chain_id": to_i64(chain.id, "chain id")?, "enabled": true,
        "$or": [{ "writer_owner": owner }, { "$expr": expired.clone() }] };
        if let Some(url) = endpoint {
            filter.insert("rpc_url", url.as_str());
        }
        let row = self.database.collection::<Document>("chains")
            .find_one_and_update(filter,
                vec![doc! { "$set": { "writer_owner": owner, "writer_until": { "$add": ["$$NOW", parseon_core::ports::storage::WRITER_LEASE_MILLIS] },
                    "writer_epoch": { "$add": [{ "$ifNull": ["$writer_epoch", 0_i64] }, { "$cond": [expired, 1_i64, 0_i64] }] }
                } }]).return_document(ReturnDocument::After).await?;
        row.map(|row| Ok(row.get_i64("writer_epoch")?)).transpose()
    }

    async fn release_writer(&self, chain: Chain, owner: &str) -> AppResult<()> {
        self.descriptors.remove(chain);
        self.chains()
            .update_one(
                doc! { "chain_id": to_i64(chain.id, "chain id")?, "writer_owner": owner },
                doc! { "$unset": { "writer_owner": "", "writer_until": "" } },
            )
            .await?;
        Ok(())
    }

    async fn load_monitors(&self, chain: Chain) -> AppResult<Vec<Monitor>> {
        let rows = self
            .monitors()
            .find(doc! { "chain_id": to_i64(chain.id, "chain id")?, "enabled": true, "completed": false })
            .sort(doc! { "id": 1 })
            .await?.try_collect().await?;
        self.descriptors.refresh(chain, rows, |row| (row.id, row.generation), Self::monitor)
    }

    async fn commit_block(&self, commit: &BlockCommit) -> AppResult<()> {
        commit.validate()?;
        let chain_id = to_i64(commit.chain.id, "chain id")?;
        let block_number = to_i64(commit.boundary.number, "block number")?;
        let hash = format!("{:#x}", commit.boundary.hash);
        let epoch = commit.writer_epoch;
        let boundary = commit.boundary;
        let commit_id = format!("{:#x}", commit.id());
        let (coverage_rows, checks) =
            monitor_checks(commit, chain_id, block_number, &hash, &commit_id)?;
        let monitors = commit
            .monitors
            .iter()
            .map(|monitor| (monitor.id, monitor.as_ref()))
            .collect::<HashMap<_, _>>();
        let documents = commit
            .results
            .iter()
            .map(|result| result_document(chain_id, &monitors, result))
            .collect::<AppResult<Vec<_>>>()?;
        let collection = self.monitors();
        let results = self.results();
        let dispositions = disposition_documents(commit, chain_id)?;
        let chains = self.chains();
        let outbox = self
            .outbox
            .map(|config| {
                Ok::<_, anyhow::Error>((
                    config,
                    parseon_core::ports::SinkBatch::from_commit(commit)?,
                ))
            })
            .transpose()?;
        let db = self.database.clone();
        let attempted_id = commit_id.clone();
        let result = self.transaction(move |session| {
            let coverage_rows = coverage_rows.clone();
            let dispositions = dispositions.clone();
            let chains = chains.clone();
            let hash = hash.clone();
            let attempted_id = attempted_id.clone();
            let db = db.clone();
            let outbox = outbox.clone();
            let collection = collection.clone();
            let results = results.clone();
            let checks = checks.clone();
            let documents = documents.clone();
            Box::pin(async move {
                renew_writer(&chains, session, chain_id, epoch, boundary).await?;
                let updated = collection
                    .update_many(
                        doc! { "$or": &checks, "chain_id": chain_id, "enabled": true, "completed": false },
                        vec![doc! { "$set": {
                            "cursor": block_number, "cursor_hash": hash, "last_commit_id": attempted_id,
                            "completed": { "$and": [
                                { "$ne": ["$end_block", null] },
                                { "$lte": ["$end_block", block_number] }
                            ] },
                            "updated_at": bson::DateTime::now()
                        } }],
                    )
                    .session(&mut *session)
                    .await?;
                anyhow::ensure!(
                    updated.matched_count == checks.len() as u64,
                    "monitor set changed before block {block_number} could be committed"
                );
                db.collection::<Document>("monitor_coverage").insert_many(coverage_rows).session(&mut *session).await?;
                for (collection, rows) in dispositions {
                    if !rows.is_empty() {
                        db.collection::<Document>(collection).insert_many(rows).session(&mut *session).await?;
                    }
                }
                if !documents.is_empty() {
                    drop(results.insert_many(documents).session(&mut *session).await?);
                }
                if let Some((config, batches)) = outbox {
                    for batch in batches {
                        crate::outbox::enqueue(&db, session, config, &batch).await?;
                    }
                }
                Ok(())
            })
        })
        .await;
        if let Err(error) = result {
            if error.downcast_ref::<tokio::time::error::Elapsed>().is_none() {
                return Err(error);
            }
            let count = self
                .database
                .collection::<Document>("monitor_coverage")
                .count_documents(doc! { "commit_id": commit_id })
                .await?;
            anyhow::ensure!(count == commit.monitors.len() as u64, "{error}");
        }
        Ok(())
    }
}

#[async_trait]
impl ChainRepository for MongoStorage {
    async fn suspend_chain(
        &self,
        conflict: parseon_core::CheckpointMismatch,
        fence: parseon_core::ports::SuspensionFence<'_>,
    ) -> anyhow::Result<bool> {
        use parseon_core::ports::SuspensionFence;
        let mut filter =
            doc! { "chain_id": to_i64(conflict.chain.id, "chain id")?, "enabled": true };
        match fence {
            SuspensionFence::Endpoint(url) => {
                filter.insert("rpc_url", url.as_str());
            }
            SuspensionFence::Writer { owner, epoch } => {
                filter.insert("writer_epoch", epoch);
                filter.insert("writer_owner", owner);
                filter.insert("$expr", doc! { "$gt": ["$writer_until", "$$NOW"] });
            }
        }
        Ok(self.chains().update_one(filter, doc! { "$set": { "enabled": false, "suspended": true, "last_conflict": bson::to_bson(&conflict)? }, "$currentDate": { "writer_until": true, "updated_at": true } }).await?.modified_count == 1)
    }

    async fn check_ready(&self) -> anyhow::Result<()> {
        self.database.run_command(doc! { "ping": 1 }).await?;
        Ok(())
    }

    async fn list_registered_chains(&self) -> AppResult<Vec<RegisteredChain>> {
        let mut rows = self.chains().find(doc! {}).sort(doc! { "chain_id": 1 }).await?;
        let mut result = Vec::new();
        while let Some(row) = rows.try_next().await? {
            result.push(RegisteredChain {
                suspended: row.suspended,
                last_conflict: row.last_conflict,
                anchor: row.anchor,
                chain: Chain::new(from_i64(row.chain_id, "chain id")?),
                rpc_url: row.rpc_url.parse()?,
                enabled: row.enabled,
            });
        }
        Ok(result)
    }

    async fn create_chain(&self, input: NewChain) -> AppResult<ChainRecord> {
        let now = bson::DateTime::now();
        let row = ChainDocument {
            suspended: false,
            last_conflict: None,
            anchor: Some(input.anchor),
            chain_id: to_i64(input.chain.id, "chain id")?,
            rpc_url: input.rpc_url.to_string(),
            enabled: input.enabled,
            created_at: now,
            updated_at: now,
            monitor_revision: 0,
        };
        if let Err(error) = self.chains().insert_one(&row).await {
            if matches!(error.kind.as_ref(), ErrorKind::Write(mongodb::error::WriteFailure::WriteError(write)) if write.code == 11000)
            {
                return Err(RegistryError::Conflict("chain already registered").into());
            }
            return Err(error.into());
        }
        Self::chain_record(&row)
    }

    async fn list_chains(&self) -> AppResult<Vec<ChainRecord>> {
        let mut rows = self.chains().find(doc! {}).sort(doc! { "chain_id": 1 }).await?;
        let mut result = Vec::new();
        while let Some(row) = rows.try_next().await? {
            result.push(Self::chain_record(&row)?);
        }
        Ok(result)
    }

    async fn get_chain(&self, chain: Chain) -> AppResult<ChainRecord> {
        let id = to_i64(chain.id, "chain id")?;
        let row = self
            .chains()
            .find_one(doc! { "chain_id": id })
            .await?
            .ok_or_else(|| anyhow::Error::new(RegistryError::NotFound("chain")))?;
        Self::chain_record(&row)
    }

    async fn update_chain(&self, chain: Chain, update: ChainUpdate) -> AppResult<ChainRecord> {
        let id = to_i64(chain.id, "chain id")?;
        let mut set = doc! { "updated_at": bson::DateTime::now() };
        let mut changes = Vec::new();
        let mut filter = doc! { "chain_id": id, "rpc_url": update.observed_url.as_str(), "last_conflict": bson::to_bson(&update.observed_conflict)? };
        if let Some(anchor) = update.anchor {
            let value = bson::to_bson(&anchor)?;
            filter.insert("$or", vec![doc! { "anchor": Bson::Null }, doc! { "anchor": &value }]);
            set.insert("anchor", value);
        }
        if let Some(url) = update.rpc_url {
            changes.push(doc! { "$ne": ["$rpc_url", { "$literal": url.as_str() }] });
            set.insert("rpc_url", doc! { "$literal": url.as_str() });
        }
        if let Some(enabled) = update.enabled {
            changes.push(doc! { "$ne": ["$enabled", enabled] });
            set.insert("enabled", enabled);
            if enabled {
                set.insert("suspended", false);
            }
        }
        if !changes.is_empty() {
            set.insert(
                "writer_until",
                doc! { "$cond": [{ "$or": changes }, "$$REMOVE", "$writer_until"] },
            );
        }
        let row = self
            .chains()
            .find_one_and_update(filter, vec![doc! { "$set": set }])
            .return_document(ReturnDocument::After)
            .await?
            .ok_or(RegistryError::Conflict("chain changed during verification"))?;
        Self::chain_record(&row)
    }

    async fn delete_chain(&self, chain: Chain) -> AppResult<()> {
        let chain_id = to_i64(chain.id, "chain id")?;
        let chains = self.chains();
        let monitors = self.monitors();
        let results = self.results();
        let coverage = self.database.collection::<Document>("monitor_coverage");
        let rejections = self.database.collection::<Document>("filter_rejections");
        let exceptions = self.database.collection::<Document>("decode_exceptions");
        self.transaction(move |session| {
            let chains = chains.clone();
            let monitors = monitors.clone();
            let results = results.clone();
            let coverage = coverage.clone();
            let rejections = rejections.clone();
            let exceptions = exceptions.clone();
            Box::pin(async move {
                let deleted =
                    chains.delete_one(doc! { "chain_id": chain_id }).session(&mut *session).await?;
                anyhow::ensure!(deleted.deleted_count == 1, RegistryError::NotFound("chain"));
                let _ = monitors
                    .delete_many(doc! { "chain_id": chain_id })
                    .session(&mut *session)
                    .await?;
                let _ = results
                    .delete_many(doc! { "chain_id": chain_id })
                    .session(&mut *session)
                    .await?;
                exceptions
                    .delete_many(doc! { "chain_id": chain_id })
                    .session(&mut *session)
                    .await?;
                rejections
                    .delete_many(doc! { "chain_id": chain_id })
                    .session(&mut *session)
                    .await?;
                coverage.delete_many(doc! { "chain_id": chain_id }).session(&mut *session).await?;
                Ok(())
            })
        })
        .await
    }
}

async fn revision_ids(db: &Database, id: i64, session: &mut ClientSession) -> AppResult<Vec<i64>> {
    let mut cursor = db
        .collection::<Document>("monitors")
        .find(doc! {"$or":[{"id":id},{"definition.rebuild.monitor_id":id}]})
        .projection(doc! {"id":1})
        .session(&mut *session)
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = cursor.next(&mut *session).await {
        ids.push(row?.get_i64("id")?);
    }
    Ok(ids)
}

#[async_trait]
impl MonitorRepository for MongoStorage {
    async fn deletion_impact(&self, target: DeletionTarget) -> AppResult<DeletionImpact> {
        let db = self.database.clone();
        self.transaction(move |session| {
            let db = db.clone();
            Box::pin(async move {
                let results = db.collection::<Document>("results");
                let (monitors, result_rows) = match target {
                    DeletionTarget::Chain(chain) => {
                        let key = doc! {"chain_id":to_i64(chain.id,"chain id")?};
                        db.collection::<Document>("chains")
                            .find_one(key.clone())
                            .projection(doc! {"_id":1})
                            .session(&mut *session)
                            .await?
                            .ok_or(RegistryError::NotFound("chain"))?;
                        (
                            db.collection::<Document>("monitors")
                                .count_documents(key.clone())
                                .session(&mut *session)
                                .await?,
                            results.count_documents(key).session(&mut *session).await?,
                        )
                    }
                    DeletionTarget::Monitor(id) => {
                        let id = to_i64(id.get(), "monitor id")?;
                        let ids = revision_ids(&db, id, session).await?;
                        anyhow::ensure!(ids.contains(&id), RegistryError::NotFound("monitor"));
                        let mut count = 0;
                        for chunk in ids.chunks(1000) {
                            count += results
                                .count_documents(doc! {"monitor_id":{"$in":chunk.to_vec()}})
                                .session(&mut *session)
                                .await?;
                        }
                        (u64::try_from(ids.len())?, count)
                    }
                };
                Ok(DeletionImpact { monitors, result_rows })
            })
        })
        .await
    }

    async fn published_revision(&self, id: MonitorId) -> AppResult<Option<MonitorId>> {
        let row = self
            .database
            .collection::<Document>("monitors")
            .find_one(doc! {"id":to_i64(id.get(),"monitor id")?})
            .projection(doc! {"active_id":1})
            .await?;
        row.and_then(|row| row.get("active_id").cloned())
            .map(|value| {
                let id =
                    value.as_i64().ok_or_else(|| anyhow::anyhow!("invalid active monitor id"))?;
                Ok(MonitorId::new(from_i64(id, "monitor id")?)?)
            })
            .transpose()
    }

    async fn promote_rebuild(
        &self,
        logical_id: MonitorId,
        source: &MonitorRecord,
        shadow: &MonitorRecord,
    ) -> AppResult<()> {
        let root = to_i64(logical_id.get(), "monitor id")?;
        let current = to_i64(source.id.get(), "monitor id")?;
        let next = to_i64(shadow.id.get(), "monitor id")?;
        let through = source.cursor.map(|n| to_i64(n, "cursor")).transpose()?;
        let end = source.end_block.map(|n| to_i64(n, "end block")).transpose()?;
        let old = doc! {"id": current, "cursor": through, "cursor_hash": source.cursor_hash.map(|hash| format!("{hash:#x}")),
        "$expr":{"$eq":[{"$ifNull":["$generation",0_i64]},source.generation]},
        "$or":[{"enabled":false},{"completed":true}]};
        let staged = doc! {"id":next,"completed":true,"cursor":through,"generation": shadow.generation,
        "cursor_hash":shadow.cursor_hash.map(|hash| format!("{hash:#x}"))};
        let promoted = doc! {"$set":{"definition.published":true,"enabled":source.enabled,
        "completed":source.completed,"end_block":end},"$currentDate":{"updated_at":true}};
        let monitors = self.database.collection::<Document>("monitors");
        let outbox = self
            .outbox
            .map(|config| {
                Ok::<_, anyhow::Error>((
                    config,
                    parseon_core::ports::SinkBatch::revision_changed(logical_id, source, shadow)?,
                ))
            })
            .transpose()?;
        let db = self.database.clone();
        self.transaction(move |session| {
            let monitors = monitors.clone();
            let (old, staged, promoted) = (old.clone(), staged.clone(), promoted.clone());
            let outbox = outbox.clone();
            let db = db.clone();
            Box::pin(async move {
                let switched = monitors
                    .update_one(
                        doc! {"id":root,"active_id":(root!=current).then_some(current)},
                        doc! {"$set":{"active_id":next},"$currentDate":{"updated_at":true}},
                    )
                    .session(&mut *session)
                    .await?;
                let frozen = monitors
                    .update_one(old, doc! {"$set":{"enabled":false}})
                    .session(&mut *session)
                    .await?;
                let activated =
                    monitors.update_one(staged, promoted).session(&mut *session).await?;
                anyhow::ensure!(
                    switched.matched_count == 1
                        && frozen.matched_count == 1
                        && activated.matched_count == 1,
                    RegistryError::Conflict("monitor changed during verification")
                );
                if let Some((config, change)) = outbox {
                    crate::outbox::enqueue(&db, session, config, &change).await?;
                }
                Ok(())
            })
        })
        .await
    }

    async fn coverage(
        &self,
        id: MonitorId,
        after: Option<u64>,
        limit: u16,
    ) -> AppResult<Vec<parseon_core::ports::storage::CoverageSpan>> {
        let after = after.map_or(-1, |value| i64::try_from(value).unwrap_or(i64::MAX));
        Ok(self
            .database
            .collection::<parseon_core::ports::storage::CoverageSpan>("monitor_coverage")
            .find(
                doc! {"monitor_id":to_i64(id.get(), "monitor id")?, "through_block":{"$gt":after}},
            )
            .sort(doc! {"through_block":1})
            .limit(i64::from(limit))
            .await?
            .try_collect()
            .await?)
    }

    async fn rejections(
        &self,
        id: MonitorId,
        after: Option<[u8; 25]>,
        limit: u16,
    ) -> AppResult<Vec<parseon_core::exception::FilterRejection>> {
        let mut filter = doc! {"monitor_id":to_i64(id.get(),"monitor id")?};
        if let Some(position) = after {
            filter.insert("position", doc! {"$gt":binary(position)});
        }
        let rows: Vec<Document> = self
            .database
            .collection::<Document>("filter_rejections")
            .find(filter)
            .sort(doc! {"position":1})
            .limit(i64::from(limit))
            .await?
            .try_collect()
            .await?;
        rows.into_iter()
            .map(|row| {
                parseon_core::exception::FilterRejection::from_key(
                    id.get(),
                    row.get_i64("generation")?,
                    B256::try_from(row.get_binary_generic("block_hash")?.as_slice())?,
                    B256::try_from(row.get_binary_generic("transaction_hash")?.as_slice())?,
                    row.get_binary_generic("position")?,
                )
            })
            .collect()
    }

    async fn exceptions(
        &self,
        id: MonitorId,
        after: &str,
        limit: u16,
    ) -> AppResult<(u64, Vec<parseon_core::exception::DecodeException>)> {
        let id = to_i64(id.get(), "monitor id")?;
        let collection = self.database.collection::<Document>("decode_exceptions");
        let total = collection.count_documents(doc! { "monitor_id": id }).await?;
        let mut rows = collection
            .find(doc! { "monitor_id": id, "position": { "$gt": after } })
            .sort(doc! { "position": 1 })
            .limit(i64::from(limit))
            .await?;
        let mut exceptions = Vec::new();
        while let Some(row) = rows.try_next().await? {
            exceptions.push(bson::from_document(row.get_document("candidate")?.clone())?);
        }
        Ok((total, exceptions))
    }

    async fn get_manifest(&self, name: &str) -> AppResult<Option<MonitorRecord>> {
        self.monitors()
            .find_one(doc! { "definition.manifest.name": name })
            .await?
            .map(Self::monitor_record)
            .transpose()
    }

    async fn count_monitors(&self) -> AppResult<usize> {
        Ok(usize::try_from(self.monitors().count_documents(doc! {}).await?)?)
    }

    async fn create_monitor(&self, input: NewMonitor) -> AppResult<MonitorRecord> {
        let template = MonitorDocument::try_from(input)?;
        let chains = self.chains();
        let counters = self.counters();
        let monitors = self.monitors();
        let row = self
            .transaction(move |session| {
                let chains = chains.clone();
                let counters = counters.clone();
                let monitors = monitors.clone();
                let mut row = template.clone();
                Box::pin(async move {
                    if let Some(identity) =
                        row.definition.as_ref().and_then(|d| d.manifest.as_ref())
                        && let Some(existing) = monitors
                            .find_one(doc! { "definition.manifest.name": &identity.name })
                            .session(&mut *session)
                            .await?
                    {
                        anyhow::ensure!(
                            existing.definition.as_ref().and_then(|d| d.manifest.as_ref())
                                == Some(identity),
                            RegistryError::Conflict(
                                "manifest name belongs to a different definition"
                            )
                        );
                        return Ok(existing);
                    }
                    let owner = chains
                        .update_one(
                            doc! { "chain_id": row.chain_id },
                            doc! { "$inc": { "monitor_revision": 1_i64 } },
                        )
                        .session(&mut *session)
                        .await?;
                    anyhow::ensure!(owner.matched_count == 1, RegistryError::NotFound("chain"));
                    if let Some(origin) = row.definition.as_ref().and_then(|d| d.rebuild) {
                        let found = monitors
                            .update_one(
                                doc! {"id":to_i64(origin.monitor_id,"monitor id")?},
                                doc! {"$inc":{"revision_nonce":1_i64}},
                            )
                            .session(&mut *session)
                            .await?;
                        anyhow::ensure!(
                            found.matched_count == 1,
                            RegistryError::NotFound("monitor")
                        );
                    }
                    let counter = counters
                        .find_one_and_update(
                            doc! { "_id": "monitors" },
                            doc! { "$inc": { "value": 1_i64 } },
                        )
                        .upsert(true)
                        .return_document(ReturnDocument::After)
                        .session(&mut *session)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("monitor counter update returned no row"))?;
                    row.id = counter.get_i64("value")?;
                    drop(monitors.insert_one(&row).session(&mut *session).await?);
                    Ok(row)
                })
            })
            .await?;
        Self::monitor_record(row)
    }

    async fn list_monitors(&self, chain: Option<Chain>) -> AppResult<Vec<MonitorRecord>> {
        let filter = match chain {
            Some(chain) => doc! { "chain_id": to_i64(chain.id, "chain id")? },
            None => doc! {},
        };
        let mut rows = self.monitors().find(filter).sort(doc! { "id": 1 }).await?;
        let mut result = Vec::new();
        while let Some(row) = rows.try_next().await? {
            result.push(Self::monitor_record(row)?);
        }
        Ok(result)
    }

    async fn get_monitor(&self, id: MonitorId) -> AppResult<MonitorRecord> {
        let id = to_i64(id.get(), "monitor id")?;
        let row = self
            .monitors()
            .find_one(doc! { "id": id })
            .await?
            .ok_or_else(|| anyhow::Error::new(RegistryError::NotFound("monitor")))?;
        Self::monitor_record(row)
    }

    async fn set_monitor_enabled(&self, id: MonitorId, enabled: bool) -> AppResult<MonitorRecord> {
        let id = to_i64(id.get(), "monitor id")?;
        let monitors = self.monitors();
        let row = self.transaction(move |session| {
            let monitors = monitors.clone();
            Box::pin(async move {
                let root = monitors.find_one_and_update(doc!{"id":id},doc!{"$currentDate":{"updated_at":true}})
                    .session(&mut *session).await?.ok_or(RegistryError::NotFound("monitor"))?;
                anyhow::ensure!(root.definition.as_ref().is_none_or(|d| d.rebuild.is_none()), RegistryError::Conflict("manage revisions through their logical monitor"));
                let row = monitors.find_one_and_update(doc!{"id":root.active_id.unwrap_or(id)},
                    vec![doc! { "$set": { "enabled": enabled, "updated_at": "$$NOW",
                    "generation": { "$add": [{ "$ifNull": ["$generation", 0_i64] }, { "$cond": [{ "$ne": ["$enabled", enabled] }, 1_i64, 0_i64] }] }
                } }]).return_document(ReturnDocument::After).session(&mut *session).await?.ok_or(RegistryError::NotFound("monitor"))?;
                Ok(row)
            })
        }).await?;
        Self::monitor_record(row)
    }

    async fn delete_monitor(&self, id: MonitorId) -> AppResult<()> {
        let id = to_i64(id.get(), "monitor id")?;
        let db = self.database.clone();
        self.transaction(move |session| {
            let db = db.clone();
            Box::pin(async move {
                let monitors = db.collection::<Document>("monitors");
                if monitors.find_one(doc! {"active_id":id}).session(&mut *session).await?.is_some()
                {
                    return Err(RegistryError::Conflict("monitor is a published revision").into());
                }
                let ids = revision_ids(&db, id, session).await?;
                anyhow::ensure!(ids.contains(&id), RegistryError::NotFound("monitor"));
                for chunk in ids.chunks(1000) {
                    let keys = doc! {"$in":chunk.to_vec()};
                    monitors.delete_many(doc! {"id":&keys}).session(&mut *session).await?;
                    for collection in
                        ["results", "monitor_coverage", "decode_exceptions", "filter_rejections"]
                    {
                        db.collection::<Document>(collection)
                            .delete_many(doc! {"monitor_id":&keys})
                            .session(&mut *session)
                            .await?;
                    }
                }
                Ok(())
            })
        })
        .await
    }
}

#[async_trait]
impl ResultRepository for MongoStorage {
    async fn result_token_key(&self) -> AppResult<Vec<u8>> {
        let row = self
            .database
            .collection::<Document>("parseon_metadata")
            .find_one(doc! {"_id":"result_pagination_key"})
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing result pagination key"))?;
        Ok(alloy::hex::decode(row.get_str("secret")?)?)
    }

    async fn query_results(
        &self,
        monitor: &MonitorRecord,
        query: ResultQuery,
    ) -> AppResult<Vec<ResultRecord>> {
        let kind = match monitor.target {
            Target::AddressActivity(_) => "address_activity",
            Target::Call(_) => "call",
            Target::Event(_) => "event",
        };
        let (mut filter, sort) = result_query(to_i64(monitor.id.get(), "monitor id")?, kind)?;
        filter.insert("block_number", doc! { "$gte":to_i64(query.from_block,"from block")?, "$lte":to_i64(query.to_block,"to block")? });
        if let Some(tx_hash) = query.tx_hash {
            filter.insert("tx_hash", format!("{tx_hash:#x}"));
        }
        if let Some(after) = query.after {
            let field = if kind == "event" { "log_index" } else { "transaction_index" };
            let block = to_i64(after.block_number, "after block")?;
            filter.insert("$or", vec![doc!{"block_number":{"$lt":block}},
                doc!{"block_number":block, field:{"$lt":after.index}},
                doc!{"block_number":block, field:after.index, "tx_hash":{"$lt":format!("{:#x}",after.tx_hash)}}]);
        }
        if let Some(field) = query.filter {
            use parseon_core::commands::ResultOperator;
            let (path, value) = bson_filter(monitor, &field)?;
            let op = match field.op {
                ResultOperator::Eq => "$eq",
                ResultOperator::Gt => "$gt",
                ResultOperator::Gte => "$gte",
                ResultOperator::Lt => "$lt",
                ResultOperator::Lte => "$lte",
            };
            filter.insert(path, doc! {op:value});
        }
        let mut rows =
            self.results().find(filter).sort(sort).limit(i64::from(query.limit.get()) + 1).await?;
        let mut result = Vec::new();
        while let Some(row) = rows.try_next().await? {
            let tx_hash = TxHash::from_str(&row.tx_hash)?;
            let block_number = from_i64(row.block_number, "block number")?;
            let params = bson_params_to_json(row.params)?;
            let identity = parseon_core::ports::storage::ResultIdentity {
                block_hash: row.block_hash.as_deref().map(B256::from_str).transpose()?,
                transaction_index: u64::try_from(row.transaction_index).ok(),
                generation: row.generation,
            };
            let address = row.source_address.as_deref().map(Address::from_str).transpose()?;
            result.push(if kind == "address_activity" {
                let activity =
                    row.activity.ok_or_else(|| anyhow::anyhow!("missing stored activity"))?;
                ResultRecord::AddressActivity { tx_hash, block_number, identity, activity }
            } else if kind == "call" {
                ResultRecord::Call { tx_hash, block_number, identity, from: address, params }
            } else {
                ResultRecord::Event {
                    identity,
                    emitter: address,
                    tx_hash,
                    log_index: from_i64(
                        row.log_index.ok_or_else(|| anyhow::anyhow!("missing log index"))?,
                        "log index",
                    )?,
                    block_number,
                    params,
                }
            });
        }
        Ok(result)
    }
}

fn bson_filter(
    monitor: &MonitorRecord,
    field: &parseon_core::commands::ResultFilter,
) -> AppResult<(String, Bson)> {
    let value = &field.value;
    let schema = match &monitor.target {
        Target::AddressActivity(_) => anyhow::bail!("activity has no ABI fields"),
        Target::Call(c) => &c.inputs,
        Target::Event(e) => &e.params,
    };
    let param =
        schema.get(field.index).ok_or_else(|| anyhow::anyhow!("unknown parameter index"))?;
    if matches!(param.ty, alloy::dyn_abi::DynSolType::Uint(_) | alloy::dyn_abi::DynSolType::Int(_))
    {
        return Ok((
            format!("numeric_keys.p{}", field.index),
            crate::numeric::key(
                &param.ty,
                value.as_str().ok_or_else(|| anyhow::anyhow!("invalid numeric literal"))?,
            )?,
        ));
    }
    let ty = param.sol_type();
    let binary = ty.starts_with("bytes")
        || ty == "function"
        || (param.indexed
            && ty != "address"
            && value.as_str().is_some_and(|s| s.starts_with("0x")));
    let value = if binary {
        Bson::Binary(Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: alloy::hex::decode(
                value.as_str().ok_or_else(|| anyhow::anyhow!("invalid binary filter"))?,
            )?,
        })
    } else {
        bson::to_bson(value)?
    };
    Ok((format!("params.{}", param.name), value))
}

fn result_document(
    chain_id: i64,
    monitors: &HashMap<MonitorId, &Monitor>,
    result: &DecodedResult,
) -> AppResult<ResultDocument> {
    match result {
        DecodedResult::AddressActivity(a) => {
            let monitor = monitors
                .get(&a.monitor_id)
                .ok_or_else(|| anyhow::anyhow!("unknown activity monitor"))?;
            anyhow::ensure!(
                matches!(*monitor.target, Target::AddressActivity(_)),
                "activity result references another monitor kind"
            );
            Ok(ResultDocument {
                chain_id,
                monitor_id: to_i64(a.monitor_id.get(), "monitor id")?,
                block_hash: Some(format!("{:#x}", a.block_hash)),
                transaction_index: to_i64(a.transaction_index, "transaction index")?,
                generation: Some(monitor.generation),
                source_address: None,
                kind: "address_activity".into(),
                tx_hash: format!("{:#x}", a.transaction_hash),
                log_index: None,
                block_number: to_i64(a.block_number, "block number")?,
                activity: Some(a.activity.clone()),
                params: Document::new(),
                numeric_keys: Document::new(),
            })
        }
        DecodedResult::Call(call) => {
            let monitor = monitors
                .get(&call.monitor_id)
                .ok_or_else(|| anyhow::anyhow!("monitor {} was not locked", call.monitor_id))?;
            let Target::Call(target) = monitor.target.as_ref() else {
                anyhow::bail!("call result references event monitor")
            };
            Ok(ResultDocument {
                activity: None,
                chain_id,
                monitor_id: to_i64(call.monitor_id.get(), "monitor id")?,
                block_hash: Some(format!("{:#x}", call.block_hash)),
                transaction_index: to_i64(call.transaction_index, "transaction index")?,
                generation: Some(monitor.generation),
                source_address: Some(format!("{:#x}", call.from)),
                kind: "call".into(),
                tx_hash: format!("{:#x}", call.transaction_hash),
                log_index: None,
                block_number: to_i64(call.block_number, "block number")?,
                params: bson_params(&target.inputs, &call.params)?,
                numeric_keys: crate::numeric::keys(&call.params),
            })
        }
        DecodedResult::Event(event) => {
            let monitor = monitors
                .get(&event.monitor_id)
                .ok_or_else(|| anyhow::anyhow!("monitor {} was not locked", event.monitor_id))?;
            let Target::Event(target) = monitor.target.as_ref() else {
                anyhow::bail!("event result references call monitor")
            };
            Ok(ResultDocument {
                activity: None,
                chain_id,
                monitor_id: to_i64(event.monitor_id.get(), "monitor id")?,
                block_hash: Some(format!("{:#x}", event.block_hash)),
                transaction_index: to_i64(event.transaction_index, "transaction index")?,
                generation: Some(monitor.generation),
                source_address: Some(format!("{:#x}", event.emitter)),
                kind: "event".into(),
                tx_hash: format!("{:#x}", event.transaction_hash),
                log_index: Some(to_i64(event.log_index, "log index")?),
                block_number: to_i64(event.block_number, "block number")?,
                params: bson_params(&target.params, &event.params)?,
                numeric_keys: crate::numeric::keys(&event.params),
            })
        }
    }
}

fn bson_params(schema: &[AbiParam], values: &[DecodedValue]) -> AppResult<Document> {
    anyhow::ensure!(schema.len() == values.len(), "parameter count mismatch");
    schema
        .iter()
        .zip(values)
        .map(|(param, value)| {
            let value = match value {
                DecodedValue::Sequence(_) | DecodedValue::TopicHash(_) => {
                    bson::to_bson(&value.canonical())?
                }
                DecodedValue::Uint(value) => Bson::String(value.to_string()),
                DecodedValue::Int(value) => Bson::String(value.to_string()),
                DecodedValue::Bool(value) => Bson::Boolean(*value),
                DecodedValue::Address(value) => Bson::String(format!("{value:#x}")),
                DecodedValue::String(value) => Bson::String(value.clone()),
                DecodedValue::Bytes(value) => Bson::Binary(Binary {
                    subtype: bson::spec::BinarySubtype::Generic,
                    bytes: value.to_vec(),
                }),
            };
            Ok((param.name.clone(), value))
        })
        .collect()
}

fn bson_params_to_json(params: Document) -> AppResult<serde_json::Value> {
    Ok(serde_json::Value::Object(
        params
            .into_iter()
            .map(|(name, value)| {
                let value = match value {
                    Bson::String(value) => serde_json::Value::String(value),
                    Bson::Boolean(value) => serde_json::Value::Bool(value),
                    value @ (Bson::Array(_) | Bson::Document(_)) => bson::from_bson(value)?,
                    Bson::Binary(value) => {
                        serde_json::Value::String(format!("0x{}", alloy::hex::encode(value.bytes)))
                    }
                    value => anyhow::bail!("invalid stored parameter value {value:?}"),
                };
                Ok((name, value))
            })
            .collect::<AppResult<_>>()?,
    ))
}

fn index(
    keys: Document,
    name: &str,
    unique: bool,
    partial_filter_expression: Option<Document>,
) -> IndexModel {
    IndexModel::builder()
        .keys(keys)
        .options(
            IndexOptions::builder()
                .name(name.to_owned())
                .unique(unique.then_some(true))
                .partial_filter_expression(partial_filter_expression)
                .build(),
        )
        .build()
}

fn binary(bytes: impl AsRef<[u8]>) -> Binary {
    Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: bytes.as_ref().to_vec() }
}

fn indexes() -> Vec<(&'static str, IndexModel)> {
    let mut indexes = vec![
        (
            "monitor_coverage",
            index(doc! {"monitor_id":1,"through_block":1}, "monitor_coverage_range", true, None),
        ),
        (
            "filter_rejections",
            index(doc! {"monitor_id":1,"position":1}, "filter_rejections_position", true, None),
        ),
        ("monitor_coverage", index(doc! {"commit_id":1}, "monitor_coverage_commit", false, None)),
        ("results", index(doc! {"numeric_keys.$**":1}, "result_numeric_keys", false, None)),
        (
            "delivery_jobs",
            index(doc! {"destination":1,"enqueued_at":1}, "delivery_age", false, None),
        ),
        (
            "delivery_subscriptions",
            index(
                doc! {"destination":1,"dead":1,"available_at":1, "_id":1},
                "delivery_ready",
                false,
                None,
            ),
        ),
        (
            "delivery_jobs",
            index(doc! {"_id.subscription":1, "_id.sequence":1}, "delivery_sequence", true, None),
        ),
        (
            "decode_exceptions",
            index(
                doc! { "monitor_id": 1, "position": 1 },
                "exceptions_monitor_position",
                true,
                None,
            ),
        ),
        ("chains", index(doc! { "chain_id": 1 }, "chains_chain_id", true, None)),
        ("monitors", index(doc! { "id": 1 }, "monitors_id", true, None)),
        (
            "monitors",
            index(
                doc! { "definition.manifest.name": 1 },
                "monitors_manifest_name",
                true,
                Some(doc! { "definition.manifest.name": { "$type": "string" } }),
            ),
        ),
        (
            "monitors",
            index(
                doc! { "chain_id": 1, "kind": 1, "address": 1, "signature_hash": 1 },
                MONITOR_TARGET_LOOKUP_INDEX,
                false,
                None,
            ),
        ),
        ("monitors", index(doc! { "chain_id": 1, "id": 1 }, "monitors_chain_order", false, None)),
    ];
    for (kind, identity, keyset, position) in [
        ("call", "results_call_identity", "results_call_keyset", "transaction_index"),
        (
            "address_activity",
            "results_activity_identity",
            "results_activity_keyset",
            "transaction_index",
        ),
        ("event", "results_event_identity", "results_event_keyset", "log_index"),
    ] {
        let condition = Some(doc! { "kind": kind });
        let mut keys = doc! { "monitor_id": 1, "tx_hash": 1 };
        if kind == "event" {
            keys.insert("log_index", 1);
        }
        indexes.push(("results", index(keys, identity, true, condition.clone())));
        indexes.push((
            "results",
            index(
                doc! { "monitor_id": 1, "block_number": -1, position: -1, "tx_hash": -1 },
                keyset,
                false,
                condition,
            ),
        ));
    }
    indexes
}

fn missing_index(error: &mongodb::error::Error) -> bool {
    matches!(
        error.kind.as_ref(),
        ErrorKind::Command(error)
            if matches!(error.code, NAMESPACE_NOT_FOUND | INDEX_NOT_FOUND)
    )
}

fn result_query(monitor_id: i64, kind: &str) -> AppResult<(Document, Document)> {
    let sort = match kind {
        "call" | "address_activity" => {
            doc! { "block_number": -1, "transaction_index":-1, "tx_hash": -1 }
        }
        "event" => doc! { "block_number": -1, "log_index": -1, "tx_hash": -1 },
        _ => anyhow::bail!("invalid monitor kind {kind}"),
    };
    Ok((doc! { "monitor_id": monitor_id, "kind": kind }, sort))
}

fn transient(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<mongodb::error::Error>()
        .is_some_and(|error| error.contains_label("TransientTransactionError"))
}

fn supports_transactions(hello: &Document) -> bool {
    hello.get_str("setName").is_ok() || hello.get_str("msg") == Ok("isdbgrid")
}

fn to_i64(value: u64, name: &str) -> AppResult<i64> {
    i64::try_from(value).map_err(|_| anyhow::anyhow!("{name} exceeds MongoDB integer range"))
}

fn from_i64(value: i64, name: &str) -> AppResult<u64> {
    u64::try_from(value).map_err(|_| anyhow::anyhow!("{name} must not be negative"))
}

fn chrono(value: bson::DateTime) -> AppResult<DateTime<Utc>> {
    DateTime::from_timestamp_millis(value.timestamp_millis())
        .ok_or_else(|| anyhow::anyhow!("invalid MongoDB timestamp"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use alloy::primitives::{I256, U256};
    use parseon_core::commands::{PageLimit, ResultQuery};
    use parseon_core::{DecodedCall, DecodedEvent};

    use super::*;

    fn param(name: &str) -> AbiParam {
        AbiParam::new(name, parse_abi_type("uint256").unwrap()).unwrap()
    }

    #[test]
    fn canonical_composites_round_trip_through_bson() {
        let schema = [
            AbiParam::new("batch", parse_abi_type("uint256[]").unwrap()).unwrap(),
            AbiParam::new("pair", parse_abi_type("uint256[2]").unwrap())
                .unwrap()
                .with_indexed(true),
        ];
        let values = [
            DecodedValue::Sequence(vec![DecodedValue::Uint(alloy::primitives::U256::MAX)]),
            DecodedValue::TopicHash(B256::repeat_byte(5)),
        ];
        let stored = bson_params(&schema, &values).unwrap();
        assert!(stored.get_array("batch").is_ok());
        assert_eq!(
            bson_params_to_json(stored).unwrap(),
            parseon_core::ports::canonical_params(&schema, &values).unwrap()
        );
    }

    #[test]
    fn bson_values_round_trip_to_canonical_json() {
        let schema = [
            param("uint"),
            AbiParam::new("int", parse_abi_type("int256").unwrap()).unwrap(),
            AbiParam::new("flag", parse_abi_type("bool").unwrap()).unwrap(),
            AbiParam::new("owner", parse_abi_type("address").unwrap()).unwrap(),
            AbiParam::new("label", parse_abi_type("string").unwrap()).unwrap(),
            AbiParam::new("data", parse_abi_type("bytes").unwrap()).unwrap(),
        ];
        let values = [
            DecodedValue::Uint(U256::from(42)),
            DecodedValue::Int(I256::try_from(-7).unwrap()),
            DecodedValue::Bool(true),
            DecodedValue::Address(Address::repeat_byte(1)),
            DecodedValue::String("hello".into()),
            DecodedValue::Bytes(vec![0xde, 0xad].into()),
        ];
        let stored = bson_params(&schema, &values).unwrap();
        assert!(matches!(stored.get("data"), Some(Bson::Binary(_))));
        assert_eq!(
            bson_params_to_json(stored).unwrap(),
            serde_json::json!({
                "uint": "42",
                "int": "-7",
                "flag": true,
                "owner": format!("{:#x}", Address::repeat_byte(1)),
                "label": "hello",
                "data": "0xdead"
            })
        );
    }

    #[test]
    fn declares_non_unique_target_lookup_and_unique_result_indexes() {
        let indexes = indexes();

        let names = indexes
            .iter()
            .map(|(_, index)| index.options.as_ref().unwrap().name.as_deref().unwrap())
            .collect::<Vec<_>>();
        assert!(!names.contains(&LEGACY_MONITOR_TARGET_INDEX));
        assert!(names.contains(&MONITOR_TARGET_LOOKUP_INDEX));
        assert!(names.contains(&"results_call_identity"));
        assert!(names.contains(&"results_event_identity"));
        assert!(names.contains(&"results_call_keyset"));
        assert!(names.contains(&"results_event_keyset"));
        let target_lookup = indexes
            .iter()
            .map(|(_, index)| index)
            .find(|index| {
                index.options.as_ref().unwrap().name.as_deref() == Some(MONITOR_TARGET_LOOKUP_INDEX)
            })
            .unwrap();
        assert_eq!(
            target_lookup.keys,
            doc! { "chain_id": 1, "kind": 1, "address": 1, "signature_hash": 1 }
        );
        assert_eq!(target_lookup.options.as_ref().unwrap().unique, None);
        for name in ["results_call_identity", "results_event_identity"] {
            let identity = indexes
                .iter()
                .map(|(_, index)| index)
                .find(|index| index.options.as_ref().unwrap().name.as_deref() == Some(name))
                .unwrap();
            assert_eq!(identity.options.as_ref().unwrap().unique, Some(true));
        }
        assert_eq!(
            result_query(7, "call").unwrap(),
            (
                doc! { "monitor_id": 7_i64, "kind": "call" },
                doc! { "block_number": -1, "transaction_index":-1, "tx_hash": -1 }
            )
        );
        assert_eq!(
            result_query(8, "event").unwrap().1,
            doc! { "block_number": -1, "log_index": -1, "tx_hash": -1 }
        );
        assert!(result_query(7, "unknown").is_err());
    }

    #[test]
    fn accepts_only_transaction_capable_topologies() {
        assert!(supports_transactions(&doc! { "setName": "rs0" }));
        assert!(supports_transactions(&doc! { "msg": "isdbgrid" }));
        assert!(!supports_transactions(&doc! { "isWritablePrimary": true }));
    }

    async fn connect_with_legacy_index() -> MongoStorage {
        let url: Url = std::env::var("MONGODB_TEST_URL")
            .unwrap_or_else(|_| "mongodb://localhost:27017/?replicaSet=rs0".into())
            .parse()
            .unwrap();
        let database = format!(
            "parseon_test_{}_{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        );
        let legacy_client = Client::with_uri_str(url.as_str()).await.unwrap();
        legacy_client
            .database(&database)
            .collection::<Document>("monitors")
            .create_index(
                IndexModel::builder()
                    .keys(doc! {
                        "chain_id": 1,
                        "kind": 1,
                        "address": 1,
                        "signature_hash": 1
                    })
                    .options(
                        IndexOptions::builder()
                            .name(Some(LEGACY_MONITOR_TARGET_INDEX.into()))
                            .unique(Some(true))
                            .build(),
                    )
                    .build(),
            )
            .await
            .unwrap();
        drop(legacy_client);
        let storage = MongoStorage::connect(&url, &database).await.unwrap();
        let index_names = storage.monitors().list_index_names().await.unwrap();
        assert!(!index_names.iter().any(|name| name == LEGACY_MONITOR_TARGET_INDEX));
        assert!(index_names.iter().any(|name| name == MONITOR_TARGET_LOOKUP_INDEX));
        storage
    }

    async fn create_chain_and_monitors(
        storage: &MongoStorage,
        chain: Chain,
    ) -> (MonitorRecord, MonitorRecord, MonitorRecord) {
        let rpc_url: Url = "http://localhost:4000/main/evm/8453".parse().unwrap();
        let test_anchor = parseon_core::ChainAnchor {
            genesis_hash: B256::ZERO,
            checkpoint_number: 0,
            checkpoint_hash: B256::ZERO,
        };
        storage
            .create_chain(NewChain {
                chain,
                anchor: test_anchor,
                rpc_url: rpc_url.clone(),
                enabled: true,
            })
            .await
            .unwrap();
        assert!(
            storage
                .create_chain(NewChain { chain, anchor: test_anchor, rpc_url, enabled: true })
                .await
                .is_err()
        );
        assert_eq!(storage.list_chains().await.unwrap().len(), 1);
        assert!(
            !storage
                .update_chain(
                    chain,
                    ChainUpdate {
                        observed_url: "http://localhost:4000/main/evm/8453".parse().unwrap(),
                        observed_conflict: None,
                        anchor: None,
                        rpc_url: None,
                        enabled: Some(false)
                    }
                )
                .await
                .unwrap()
                .enabled
        );

        let target = Target::Call(CallTarget {
            address: Address::repeat_byte(1),
            selector: Selector::repeat_byte(2),
            inputs: Vec::new(),
        });
        let input = NewMonitor {
            definition: parseon_core::ports::storage::DefinitionMetadata::new(
                "function f()".into(),
                None,
            ),
            decode_policy: parseon_core::monitor::DecodePolicy::Strict,
            chain,
            target,
            start_block: 10,
            end_block: None,
            filter: None,
        };
        let monitor = storage.create_monitor(input.clone()).await.unwrap();
        assert_eq!(monitor.id.get(), 1);
        let duplicate_monitor = storage.create_monitor(input).await.unwrap();
        assert_eq!(duplicate_monitor.id.get(), 2);
        let event = storage
            .create_monitor(NewMonitor {
                definition: parseon_core::ports::storage::DefinitionMetadata::new(
                    "event Transfer()".into(),
                    None,
                ),
                decode_policy: parseon_core::monitor::DecodePolicy::Quarantine,
                chain,
                target: Target::Event(EventTarget {
                    address: Address::repeat_byte(3),
                    topic0: B256::repeat_byte(4),
                    params: Vec::new(),
                }),
                start_block: 10,
                end_block: None,
                filter: None,
            })
            .await
            .unwrap();
        assert_eq!(event.id.get(), 3);

        (monitor, duplicate_monitor, event)
    }

    fn call(monitor_id: MonitorId, hash: u8, block_number: u64) -> DecodedResult {
        DecodedResult::Call(DecodedCall {
            block_hash: B256::ZERO,
            transaction_index: u64::from(hash),
            monitor_id,
            block_number,
            transaction_hash: B256::repeat_byte(hash),
            from: Address::repeat_byte(5),
            to: Address::repeat_byte(1),
            params: Vec::new(),
        })
    }

    fn boundary(chain: Chain, number: u64) -> parseon_core::BlockRef {
        parseon_core::BlockRef { chain, number, hash: B256::ZERO, parent_hash: B256::ZERO }
    }

    async fn check_call_pages(
        storage: &MongoStorage,
        monitor: &MonitorRecord,
        duplicate_monitor: &MonitorRecord,
    ) {
        let page = storage
            .query_results(
                monitor,
                ResultQuery {
                    limit: PageLimit::new(1),
                    from_block: 0,
                    to_block: 12,
                    after: Some(parseon_core::commands::ResultPosition {
                        block_number: 12,
                        index: 3,
                        tx_hash: B256::repeat_byte(3),
                    }),
                    filter: None,
                    tx_hash: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            page.as_slice(),
            [
                ResultRecord::Call { block_number: 11, .. },
                ResultRecord::Call { block_number: 10, .. }
            ]
        ));
        assert!(matches!(
            storage
                .query_results(
                    duplicate_monitor,
                    ResultQuery {
                        limit: PageLimit::new(1),
                        from_block: 0,
                        to_block: 100,
                        after: None,
                        filter: None,
                        tx_hash: None,
                    }
                )
                .await
                .unwrap()
                .as_slice(),
            [ResultRecord::Call { block_number: 10, .. }]
        ));
    }

    async fn reject_cross_chain(
        storage: &MongoStorage,
        chain: Chain,
        writer_epoch: i64,
        runtime_monitor: &Arc<Monitor>,
    ) {
        let cross_chain_commit = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain: Chain::new(1),
            from_block: 13,
            boundary: boundary(chain, 13),
            writer_epoch,
            monitors: vec![Arc::clone(runtime_monitor)],
            results: Vec::new(),
        };
        assert!(storage.commit_block(&cross_chain_commit).await.is_err());
    }

    async fn check_call_commits(
        storage: &MongoStorage,
        chain: Chain,
        monitor: &MonitorRecord,
        duplicate_monitor: &MonitorRecord,
    ) -> Arc<Monitor> {
        storage
            .update_chain(
                chain,
                ChainUpdate {
                    observed_url: "http://localhost:4000/main/evm/8453".parse().unwrap(),
                    observed_conflict: None,
                    anchor: None,
                    rpc_url: None,
                    enabled: Some(true),
                },
            )
            .await
            .unwrap();
        let writer_epoch = storage.acquire_writer(chain, "primary", None).await.unwrap().unwrap();
        assert_eq!(storage.acquire_writer(chain, "backup", None).await.unwrap(), None);
        let mut runtime_monitors = storage
            .load_monitors(chain)
            .await
            .unwrap()
            .into_iter()
            .map(|monitor| (monitor.id, Arc::new(monitor)))
            .collect::<HashMap<_, _>>();
        let runtime_monitor = runtime_monitors.remove(&monitor.id).unwrap();
        let runtime_duplicate = runtime_monitors.remove(&duplicate_monitor.id).unwrap();
        for (hash, block_number) in [(1, 10), (2, 11), (3, 12)] {
            let mut monitors = vec![Arc::clone(&runtime_monitor)];
            let mut results = vec![call(monitor.id, hash, block_number)];
            if block_number == 10 {
                monitors.push(Arc::clone(&runtime_duplicate));
                results.push(call(duplicate_monitor.id, hash, block_number));
            }
            let commit = BlockCommit {
                rejections: Vec::new(),
                exceptions: Vec::new(),
                chain,
                from_block: block_number,
                boundary: boundary(chain, block_number),
                writer_epoch,
                monitors,
                results,
            };
            storage.commit_block(&commit).await.unwrap();
        }
        assert_eq!(storage.get_monitor(monitor.id).await.unwrap().cursor, Some(12));
        assert_eq!(storage.get_monitor(duplicate_monitor.id).await.unwrap().cursor, Some(10));
        let duplicate_commit = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain,
            from_block: 13,
            boundary: boundary(chain, 13),
            writer_epoch,
            monitors: vec![Arc::clone(&runtime_monitor)],
            results: vec![call(monitor.id, 3, 12)],
        };
        assert!(storage.commit_block(&duplicate_commit).await.is_err());
        assert_eq!(
            storage.get_monitor(monitor.id).await.unwrap().cursor,
            Some(12),
            "duplicate result must roll back cursor advancement"
        );
        check_call_pages(storage, monitor, duplicate_monitor).await;
        assert!(!storage.set_monitor_enabled(duplicate_monitor.id, false).await.unwrap().enabled);
        assert!(storage.get_monitor(monitor.id).await.unwrap().enabled);
        assert!(
            storage
                .load_monitors(chain)
                .await
                .unwrap()
                .iter()
                .all(|monitor| monitor.id != duplicate_monitor.id)
        );
        assert!(storage.set_monitor_enabled(duplicate_monitor.id, true).await.unwrap().enabled);
        let stale_generation = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain,
            from_block: 11,
            boundary: boundary(chain, 11),
            writer_epoch,
            monitors: vec![runtime_duplicate],
            results: Vec::new(),
        };
        assert!(storage.commit_block(&stale_generation).await.is_err());
        let stale_cursor = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain,
            from_block: 10,
            boundary: boundary(chain, 10),
            writer_epoch,
            monitors: vec![Arc::clone(&runtime_monitor)],
            results: Vec::new(),
        };
        assert!(storage.commit_block(&stale_cursor).await.is_err());
        assert_eq!(storage.get_monitor(monitor.id).await.unwrap().cursor, Some(12));
        reject_cross_chain(storage, chain, writer_epoch, &runtime_monitor).await;
        runtime_monitor
    }

    async fn check_event_commit(
        storage: &MongoStorage,
        chain: Chain,
        event: &MonitorRecord,
        writer_epoch: i64,
    ) {
        let runtime_event = Arc::new(
            storage
                .load_monitors(chain)
                .await
                .unwrap()
                .into_iter()
                .find(|row| row.id == event.id)
                .unwrap(),
        );
        let event_commit = BlockCommit {
            rejections: Vec::new(),
            exceptions: vec![parseon_core::exception::DecodeException {
                monitor_id: event.id.get(),
                generation: runtime_event.generation,
                block_number: 13,
                block_hash: B256::ZERO,
                transaction_index: 3,
                transaction_hash: B256::repeat_byte(3),
                decoder_version: "test".into(),
                reason: "missing topic".into(),
                raw: parseon_core::exception::RawCandidate::Event {
                    emitter: Address::repeat_byte(3),
                    log_index: 4,
                    topics: vec![],
                    data: vec![].into(),
                },
            }],
            chain,
            from_block: 10,
            boundary: boundary(chain, 14),
            writer_epoch,
            monitors: vec![runtime_event],
            results: [1, 2]
                .into_iter()
                .map(|log_index| {
                    DecodedResult::Event(DecodedEvent {
                        block_hash: B256::ZERO,
                        transaction_index: 0,
                        emitter: Address::ZERO,
                        monitor_id: event.id,
                        block_number: 14,
                        transaction_hash: B256::repeat_byte(9),
                        log_index,
                        params: Vec::new(),
                    })
                })
                .collect(),
        };
        storage.commit_block(&event_commit).await.unwrap();
        let (count, failures) = storage.exceptions(event.id, "", 10).await.unwrap();
        assert_eq!(count, 1);
        assert!(failures[0].replay(event).is_err());
        assert!(
            storage.exceptions(event.id, &failures[0].position(), 10).await.unwrap().1.is_empty()
        );
        assert!(matches!(
            storage
                .query_results(
                    event,
                    ResultQuery {
                        limit: PageLimit::new(1),
                        from_block: 0,
                        to_block: 100,
                        after: None,
                        filter: None,
                        tx_hash: None,
                    }
                )
                .await
                .unwrap()
                .as_slice(),
            [ResultRecord::Event { log_index: 2, .. }, ..]
        ));
    }

    #[tokio::test]
    #[ignore = "requires `docker compose --profile mongodb up -d`"]
    async fn compose_crud_duplicate_targets_transactions_ordering_pagination_and_cascades() {
        let storage = connect_with_legacy_index().await;
        let chain = Chain::new(8453);
        let (monitor, duplicate_monitor, event) = create_chain_and_monitors(&storage, chain).await;
        let runtime_monitor =
            check_call_commits(&storage, chain, &monitor, &duplicate_monitor).await;
        let old_url = storage.get_chain(chain).await.unwrap().rpc_url;
        let new_url: Url = "http://localhost:9001".parse().unwrap();
        assert_eq!(storage.published_boundary(chain).await.unwrap(), Some(boundary(chain, 12)));
        let rotation = ChainUpdate {
            observed_url: old_url.clone(),
            observed_conflict: None,
            anchor: None,
            rpc_url: Some(new_url.clone()),
            enabled: None,
        };
        storage.update_chain(chain, rotation.clone()).await.unwrap();
        assert!(storage.update_chain(chain, rotation).await.is_err());
        assert_eq!(storage.acquire_writer(chain, "primary", Some(&old_url)).await.unwrap(), None);
        let writer_epoch =
            storage.acquire_writer(chain, "backup", Some(&new_url)).await.unwrap().unwrap();
        assert!(writer_epoch > 1);
        let old_worker = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain,
            from_block: 13,
            boundary: boundary(chain, 13),
            writer_epoch: writer_epoch - 1,
            monitors: vec![Arc::clone(&runtime_monitor)],
            results: Vec::new(),
        };
        assert!(storage.commit_block(&old_worker).await.is_err());
        let concurrent_commit = BlockCommit {
            rejections: Vec::new(),
            exceptions: Vec::new(),
            chain,
            from_block: 13,
            boundary: boundary(chain, 13),
            writer_epoch,
            monitors: vec![runtime_monitor],
            results: vec![call(monitor.id, 4, 13)],
        };
        let (deleted, committed) = tokio::join!(
            storage.delete_monitor(monitor.id),
            storage.commit_block(&concurrent_commit)
        );
        deleted.unwrap();
        drop(committed);
        assert_eq!(
            storage
                .results()
                .count_documents(doc! { "monitor_id": i64::try_from(monitor.id.get()).unwrap() })
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            storage
                .results()
                .count_documents(
                    doc! { "monitor_id": i64::try_from(duplicate_monitor.id.get()).unwrap() }
                )
                .await
                .unwrap(),
            1
        );
        assert!(storage.get_monitor(duplicate_monitor.id).await.is_ok());

        check_event_commit(&storage, chain, &event, writer_epoch).await;
        assert_eq!(storage.results().count_documents(doc! {}).await.unwrap(), 3);
        storage.delete_chain(chain).await.unwrap();
        assert_eq!(storage.count_monitors().await.unwrap(), 0);
        assert_eq!(storage.results().count_documents(doc! {}).await.unwrap(), 0);
        assert_eq!(storage.exceptions(event.id, "", 10).await.unwrap().0, 0);
        storage.database.drop().await.unwrap();
    }
}

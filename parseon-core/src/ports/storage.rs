use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::abi::AbiParam;
use crate::filter::FilterDefinition;
use crate::monitor::Monitor;
use crate::{
    BlockNumber, Chain, ChainAnchor, DecodedResult, DecodedValue, MonitorId, Target, TxHash, Url,
};

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error("{0}")]
    Conflict(&'static str),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CoverageSpan {
    #[serde(default)]
    pub filter_rejections_tracked: bool,
    pub from_block: BlockNumber,
    pub through_block: BlockNumber,
    pub block_hash: crate::B256,
    pub parent_hash: crate::B256,
    pub generation: i64,
    pub commit_id: crate::B256,
}

#[derive(Debug, Clone)]
pub struct BlockCommit {
    pub chain: Chain,
    pub from_block: BlockNumber,
    pub boundary: crate::BlockRef,
    pub writer_epoch: i64,
    pub monitors: Vec<Arc<Monitor>>,
    pub results: Vec<DecodedResult>,
    pub exceptions: Vec<crate::exception::DecodeException>,
    pub rejections: Vec<crate::exception::FilterRejection>,
}

pub const WRITER_LEASE_MILLIS: i64 = 120_000;

impl BlockCommit {
    #[must_use]
    pub fn id(&self) -> crate::B256 {
        let mut digest = alloy::primitives::Keccak256::new();
        digest.update(self.chain.id.to_be_bytes());
        digest.update(self.from_block.to_be_bytes());
        digest.update(self.boundary.number.to_be_bytes());
        digest.update(self.boundary.hash);
        let mut members = self
            .monitors
            .iter()
            .map(|monitor| (monitor.id, monitor.generation))
            .collect::<Vec<_>>();
        members.sort_unstable();
        for (id, generation) in members {
            digest.update(id.get().to_be_bytes());
            digest.update(generation.to_be_bytes());
        }
        digest.finalize()
    }

    #[must_use]
    pub fn expected_cursor(&self, monitor: &Monitor) -> Option<BlockNumber> {
        (self.from_block > monitor.start_block).then(|| self.from_block - 1)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.boundary.chain == self.chain
                && self.monitors.iter().all(|monitor| monitor.chain == self.chain),
            "cross-chain monitor set rejected for chain {}",
            self.chain.id
        );
        anyhow::ensure!(
            !self.monitors.is_empty() && self.from_block <= self.boundary.number,
            "invalid commit range"
        );
        let mut ids = std::collections::BTreeSet::new();
        for monitor in &self.monitors {
            anyhow::ensure!(
                ids.insert(monitor.id)
                    && monitor.needs_block(self.from_block)
                    && monitor.covers(self.boundary.number),
                "invalid monitor range"
            );
        }
        let mut hashes =
            std::collections::BTreeMap::from([(self.boundary.number, self.boundary.hash)]);
        let mut check_hash = |number, hash| {
            if let Some(expected) = hashes.insert(number, hash)
                && expected != hash
            {
                return Err(crate::CheckpointMismatch {
                    chain: self.chain,
                    number,
                    expected,
                    observed: hash,
                }
                .into());
            }
            Ok::<_, anyhow::Error>(())
        };
        for exception in &self.exceptions {
            check_hash(exception.block_number, exception.block_hash)?;
            anyhow::ensure!(
                (self.from_block..=self.boundary.number).contains(&exception.block_number)
                    && self.monitors.iter().any(|monitor| monitor.id.get() == exception.monitor_id
                        && monitor.generation == exception.generation
                        && monitor.decode_policy == crate::monitor::DecodePolicy::Quarantine),
                "invalid quarantined exception"
            );
        }
        for rejected in &self.rejections {
            check_hash(rejected.block_number, rejected.block_hash)?;
            anyhow::ensure!(
                (self.from_block..=self.boundary.number).contains(&rejected.block_number)
                    && self.monitors.iter().any(|monitor| monitor.id.get() == rejected.monitor_id
                        && monitor.generation == rejected.generation
                        && matches!(monitor.target.as_ref(), crate::Target::Event(_))
                            == rejected.log_index.is_some()),
                "invalid filter rejection"
            );
        }
        for result in &self.results {
            let (id, number, hash) = match result {
                DecodedResult::AddressActivity(a) => (a.monitor_id, a.block_number, a.block_hash),
                DecodedResult::Call(call) => (call.monitor_id, call.block_number, call.block_hash),
                DecodedResult::Event(event) => {
                    (event.monitor_id, event.block_number, event.block_hash)
                }
            };
            check_hash(number, hash)?;
            anyhow::ensure!(
                ids.contains(&id) && (self.from_block..=self.boundary.number).contains(&number),
                "result outside commit"
            );
        }
        Ok(())
    }
}

#[async_trait]
pub trait IndexStorage: Send + Sync {
    async fn published_boundary(&self, _chain: Chain) -> anyhow::Result<Option<crate::BlockRef>> {
        Ok(None)
    }
    async fn acquire_writer(
        &self,
        chain: Chain,
        owner: &str,
        endpoint: Option<&Url>,
    ) -> anyhow::Result<Option<i64>>;
    async fn release_writer(&self, chain: Chain, owner: &str) -> anyhow::Result<()>;
    async fn load_monitors(&self, chain: Chain) -> anyhow::Result<Vec<Monitor>>;

    async fn commit_block(&self, commit: &BlockCommit) -> anyhow::Result<()>;
}

#[derive(Clone, PartialEq, Eq)]
pub struct RegisteredChain {
    pub suspended: bool,
    pub last_conflict: Option<crate::CheckpointMismatch>,
    pub anchor: Option<ChainAnchor>,
    pub chain: Chain,
    pub rpc_url: Url,
    pub enabled: bool,
}

#[derive(Clone, Copy)]
pub enum SuspensionFence<'a> {
    Endpoint(&'a Url),
    Writer { owner: &'a str, epoch: i64 },
}

#[async_trait]
pub trait ChainRepository: Send + Sync {
    async fn suspend_chain(
        &self,
        conflict: crate::CheckpointMismatch,
        fence: SuspensionFence<'_>,
    ) -> anyhow::Result<bool>;
    async fn check_ready(&self) -> anyhow::Result<()>;
    async fn list_registered_chains(&self) -> anyhow::Result<Vec<RegisteredChain>>;
    async fn create_chain(&self, chain: NewChain) -> anyhow::Result<ChainRecord>;
    async fn list_chains(&self) -> anyhow::Result<Vec<ChainRecord>>;
    async fn get_chain(&self, chain: Chain) -> anyhow::Result<ChainRecord>;
    async fn update_chain(&self, chain: Chain, update: ChainUpdate) -> anyhow::Result<ChainRecord>;
    async fn delete_chain(&self, chain: Chain) -> anyhow::Result<()>;
}

#[derive(Debug, Clone)]
pub struct NewChain {
    pub anchor: ChainAnchor,
    pub chain: Chain,
    pub rpc_url: Url,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub struct ChainUpdate {
    pub observed_url: Url,
    pub observed_conflict: Option<crate::CheckpointMismatch>,
    pub anchor: Option<ChainAnchor>,
    pub rpc_url: Option<Url>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct ChainRecord {
    pub suspended: bool,
    pub last_conflict: Option<crate::CheckpointMismatch>,
    pub anchor: Option<ChainAnchor>,
    pub chain: Chain,
    pub rpc_url: Url,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MonitorKind {
    AddressActivity,
    Call,
    Event,
}

impl MonitorKind {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AddressActivity => "address_activity",
            Self::Call => "call",
            Self::Event => "event",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ManifestIdentity {
    pub name: String,
    pub fingerprint: crate::B256,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RebuildOrigin {
    #[serde(default)]
    pub definition_fingerprint: Option<crate::B256>,
    #[serde(default)]
    pub changed_definition: bool,
    #[serde(default)]
    pub source_revision: Option<u64>,
    pub monitor_id: u64,
    pub generation: i64,
    pub through: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DefinitionMetadata {
    #[serde(default)]
    pub published: bool,
    #[serde(default)]
    pub activation: crate::monitor::Activation,
    pub abi_fragment: Option<String>,
    pub abi_hash: Option<crate::B256>,
    #[serde(default)]
    pub rebuild: Option<RebuildOrigin>,
    pub manifest: Option<ManifestIdentity>,
}

impl DefinitionMetadata {
    pub fn delivery(definition: Option<&Self>) -> anyhow::Result<crate::monitor::DeliveryRoute> {
        use crate::monitor::DeliveryRoute;
        match definition.and_then(|d| d.rebuild.map(|origin| (d.published, origin))) {
            None => Ok(DeliveryRoute::Original),
            Some((true, origin)) => {
                Ok(DeliveryRoute::Published(MonitorId::new(origin.monitor_id)?))
            }
            Some((false, _)) => Ok(DeliveryRoute::Shadow),
        }
    }

    pub fn initial_generation(&self) -> anyhow::Result<i64> {
        self.rebuild.map_or(Ok(0), |origin| {
            origin
                .generation
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("monitor generation overflow"))
        })
    }

    #[must_use]
    pub fn new(abi_fragment: String, manifest: Option<ManifestIdentity>) -> Self {
        Self::from_fragment(Some(abi_fragment), manifest)
    }

    pub(crate) fn from_fragment(
        abi_fragment: Option<String>,
        manifest: Option<ManifestIdentity>,
    ) -> Self {
        Self {
            activation: crate::monitor::Activation::default(),
            published: false,
            abi_hash: abi_fragment.as_ref().map(alloy::primitives::keccak256),
            abi_fragment,
            manifest,
            rebuild: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewMonitor {
    pub definition: DefinitionMetadata,
    pub decode_policy: crate::monitor::DecodePolicy,
    pub chain: Chain,
    pub target: Target,
    pub start_block: BlockNumber,
    pub end_block: Option<BlockNumber>,
    pub filter: Option<FilterDefinition>,
}

#[derive(Debug, Clone)]
pub struct MonitorRecord {
    pub active_revision: Option<MonitorId>,
    pub definition: Option<DefinitionMetadata>,
    pub decode_policy: crate::monitor::DecodePolicy,
    pub id: MonitorId,
    pub chain: Chain,
    pub target: Target,
    pub start_block: BlockNumber,
    pub end_block: Option<BlockNumber>,
    pub generation: i64,
    pub cursor_hash: Option<crate::B256>,
    pub cursor: Option<BlockNumber>,
    pub completed: bool,
    pub enabled: bool,
    pub filter: Option<FilterDefinition>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl MonitorRecord {
    pub fn use_progress(&mut self, active: &Self) {
        self.target.clone_from(&active.target);
        self.filter.clone_from(&active.filter);
        self.decode_policy = active.decode_policy;
        if let (Some(logical), Some(physical)) = (&mut self.definition, &active.definition) {
            logical.activation = physical.activation;
            logical.abi_hash = physical.abi_hash;
            logical.abi_fragment.clone_from(&physical.abi_fragment);
            if let (Some(identity), Some(fingerprint)) =
                (&mut logical.manifest, physical.rebuild.and_then(|r| r.definition_fingerprint))
            {
                identity.fingerprint = fingerprint;
            }
        }
        self.cursor = active.cursor;
        self.cursor_hash = active.cursor_hash;
        self.generation = active.generation;
        self.completed = active.completed;
        self.enabled = active.enabled;
        self.updated_at = active.updated_at;
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ResultIdentity {
    pub block_hash: Option<crate::B256>,
    pub transaction_index: Option<u64>,
    pub generation: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResultRecord {
    AddressActivity {
        tx_hash: TxHash,
        block_number: BlockNumber,
        #[serde(flatten)]
        identity: ResultIdentity,
        #[serde(flatten)]
        activity: crate::activity::AddressActivity,
    },
    Call {
        tx_hash: TxHash,
        block_number: BlockNumber,
        #[serde(flatten)]
        identity: ResultIdentity,
        from: Option<crate::Address>,
        params: serde_json::Value,
    },
    Event {
        tx_hash: TxHash,
        log_index: u64,
        block_number: BlockNumber,
        #[serde(flatten)]
        identity: ResultIdentity,
        emitter: Option<crate::Address>,
        params: serde_json::Value,
    },
}

impl ResultRecord {
    pub fn position(&self) -> anyhow::Result<crate::commands::ResultPosition> {
        let (block_number, index, tx_hash) = match self {
            Self::AddressActivity { tx_hash, block_number, identity, .. }
            | Self::Call { tx_hash, block_number, identity, .. } => (
                *block_number,
                identity.transaction_index.map(i64::try_from).transpose()?.unwrap_or(-1),
                *tx_hash,
            ),
            Self::Event { tx_hash, block_number, log_index, .. } => {
                (*block_number, i64::try_from(*log_index)?, *tx_hash)
            }
        };
        Ok(crate::commands::ResultPosition { block_number, index, tx_hash })
    }
}

#[derive(Clone, Copy)]
pub enum DeletionTarget {
    Chain(Chain),
    Monitor(MonitorId),
}

#[derive(Clone, Copy)]
pub struct DeletionImpact {
    pub monitors: u64,
    pub result_rows: u64,
}

#[async_trait]
pub trait MonitorRepository: Send + Sync {
    async fn deletion_impact(&self, target: DeletionTarget) -> anyhow::Result<DeletionImpact>;
    async fn coverage(
        &self,
        id: MonitorId,
        after: Option<u64>,
        limit: u16,
    ) -> anyhow::Result<Vec<CoverageSpan>>;
    async fn published_revision(&self, id: MonitorId) -> anyhow::Result<Option<MonitorId>>;
    async fn promote_rebuild(
        &self,
        logical_id: MonitorId,
        source: &MonitorRecord,
        shadow: &MonitorRecord,
    ) -> anyhow::Result<()>;

    async fn rejections(
        &self,
        id: MonitorId,
        after: Option<[u8; 25]>,
        limit: u16,
    ) -> anyhow::Result<Vec<crate::exception::FilterRejection>>;

    async fn exceptions(
        &self,
        id: MonitorId,
        after: &str,
        limit: u16,
    ) -> anyhow::Result<(u64, Vec<crate::exception::DecodeException>)>;
    async fn get_manifest(&self, name: &str) -> anyhow::Result<Option<MonitorRecord>>;
    async fn count_monitors(&self) -> anyhow::Result<usize>;
    async fn create_monitor(&self, monitor: NewMonitor) -> anyhow::Result<MonitorRecord>;
    async fn list_monitors(&self, chain: Option<Chain>) -> anyhow::Result<Vec<MonitorRecord>>;
    async fn get_monitor(&self, id: MonitorId) -> anyhow::Result<MonitorRecord>;
    async fn set_monitor_enabled(
        &self,
        id: MonitorId,
        enabled: bool,
    ) -> anyhow::Result<MonitorRecord>;
    async fn delete_monitor(&self, id: MonitorId) -> anyhow::Result<()>;
}

#[async_trait]
pub trait ResultRepository: Send + Sync {
    async fn result_token_key(&self) -> anyhow::Result<Vec<u8>>;

    async fn query_results(
        &self,
        monitor: &MonitorRecord,
        query: crate::commands::ResultQuery,
    ) -> anyhow::Result<Vec<ResultRecord>>;
}

pub fn canonical_params(
    schema: &[AbiParam],
    values: &[DecodedValue],
) -> anyhow::Result<serde_json::Value> {
    anyhow::ensure!(schema.len() == values.len(), "parameter count mismatch");
    Ok(serde_json::Value::Object(
        schema
            .iter()
            .zip(values)
            .map(|(param, value)| (param.name.clone(), value.canonical()))
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use alloy::primitives::{Address, I256, U256};

    use super::*;
    use crate::abi::parse_abi_type;

    #[test]
    fn canonically_encodes_every_scalar_parameter_kind() {
        let param = |name, ty| AbiParam::new(name, parse_abi_type(ty).unwrap()).unwrap();
        let schema = [
            param("uint", "uint256"),
            param("int", "int256"),
            param("flag", "bool"),
            param("owner", "address"),
            param("label", "string"),
            param("data", "bytes"),
        ];
        let values = [
            DecodedValue::Uint(U256::from(42)),
            DecodedValue::Int(I256::try_from(-7).unwrap()),
            DecodedValue::Bool(true),
            DecodedValue::Address(Address::repeat_byte(1)),
            DecodedValue::String("hello".into()),
            DecodedValue::Bytes(vec![0xde, 0xad].into()),
        ];
        assert_eq!(
            canonical_params(&schema, &values).unwrap(),
            serde_json::json!({
                "uint": "42",
                "int": "-7",
                "flag": true,
                "owner": format!("{:#x}", Address::repeat_byte(1)),
                "label": "hello",
                "data": "0xdead"
            })
        );
        assert!(canonical_params(&schema, &values[..5]).is_err());
    }
}

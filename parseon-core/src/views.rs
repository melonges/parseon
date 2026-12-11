use chrono::{DateTime, Utc};

use crate::abi::AbiParam;
use crate::filter::FilterExpression;
use crate::ports::{ChainRecord, MonitorKind, MonitorRecord};
use crate::{Address, B256, BlockNumber, ChainId, MonitorId, Selector, Target};

#[derive(Debug, Clone)]
pub struct ChainView {
    pub last_conflict: Option<crate::CheckpointMismatch>,
    pub anchor: Option<crate::ChainAnchor>,
    pub chain_id: ChainId,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<ChainRecord> for ChainView {
    fn from(record: ChainRecord) -> Self {
        Self {
            anchor: record.anchor,
            last_conflict: record.last_conflict,
            chain_id: record.chain.id,
            enabled: record.enabled,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

#[derive(Debug, serde::Serialize)]
pub struct HistoryProbe {
    pub status: &'static str,
    pub block_number: Option<u64>,
    pub block_hash: Option<B256>,
    pub source: Option<&'static str>,
    pub dataset: Option<&'static str>,
    pub checked: Option<&'static str>,
}

#[derive(Debug, serde::Serialize)]
pub struct ManifestPlan {
    pub history_probe: HistoryProbe,
    pub name: String,
    pub action: &'static str,
    pub source: &'static str,
    pub target_hash: Option<String>,
    pub abi_hash: Option<B256>,
    pub existing_monitor_id: Option<u64>,
    pub start_block: u64,
    pub finalized_head: u64,
    pub scan_through: Option<u64>,
    pub estimated_heights: u64,
}

#[derive(Debug, Clone)]
pub struct MonitorView {
    pub definition: Option<crate::ports::storage::DefinitionMetadata>,
    pub decode_policy: crate::monitor::DecodePolicy,
    pub id: MonitorId,
    pub chain_id: ChainId,
    pub address: Address,
    pub kind: MonitorKind,
    pub selector: Option<Selector>,
    pub topic0: Option<B256>,
    pub param_schema: Vec<AbiParam>,
    pub start_block: BlockNumber,
    pub end_block: Option<BlockNumber>,
    pub generation: i64,
    pub cursor_hash: Option<crate::B256>,
    pub cursor: Option<BlockNumber>,
    pub completed: bool,
    pub enabled: bool,
    pub filter: Option<FilterExpression>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<MonitorRecord> for MonitorView {
    fn from(record: MonitorRecord) -> Self {
        let filter = record.filter.map(|filter| filter.expression);
        let (address, kind, selector, topic0, param_schema) = match record.target {
            Target::AddressActivity(address) => {
                (address, MonitorKind::AddressActivity, None, None, Vec::new())
            }
            Target::Call(target) => {
                (target.address, MonitorKind::Call, Some(target.selector), None, target.inputs)
            }
            Target::Event(target) => {
                (target.address, MonitorKind::Event, None, Some(target.topic0), target.params)
            }
        };
        Self {
            id: record.id,
            definition: record.definition,
            chain_id: record.chain.id,
            address,
            kind,
            selector,
            topic0,
            param_schema,
            start_block: record.start_block,
            end_block: record.end_block,
            decode_policy: record.decode_policy,
            generation: record.generation,
            cursor_hash: record.cursor_hash,
            cursor: record.cursor,
            completed: record.completed,
            enabled: record.enabled,
            filter,
            created_at: record.created_at,
            updated_at: record.updated_at,
        }
    }
}

pub use crate::ports::ResultRecord as MonitorResultView;

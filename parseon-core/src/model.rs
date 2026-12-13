use std::fmt;
use std::num::NonZeroU64;

pub use alloy::primitives::{Address, B256, BlockNumber, Bytes, ChainId, Selector, TxHash};
use alloy::primitives::{I256, U256};
pub use url::Url;

use crate::abi::AbiParam;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Chain {
    pub id: ChainId,
}

impl Chain {
    #[must_use]
    pub const fn new(id: ChainId) -> Self {
        Self { id }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MonitorId(NonZeroU64);

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("monitor id must be positive")]
pub struct InvalidMonitorId;

impl MonitorId {
    pub fn new(id: u64) -> Result<Self, InvalidMonitorId> {
        NonZeroU64::new(id).map(Self).ok_or(InvalidMonitorId)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

impl fmt::Display for MonitorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Cursor(pub Option<BlockNumber>);

impl Cursor {
    #[must_use]
    pub fn next(self, start_block: BlockNumber) -> BlockNumber {
        self.0.map_or(start_block, |block| block.saturating_add(1))
    }
}

#[derive(Debug, Clone)]
pub enum Target {
    AddressActivity(Address),
    Call(CallTarget),
    Event(EventTarget),
}

#[derive(Debug, Clone)]
pub struct CallTarget {
    pub address: Address,
    pub selector: Selector,
    pub inputs: Vec<AbiParam>,
}

#[derive(Debug, Clone)]
pub struct EventTarget {
    pub address: Address,
    pub topic0: B256,
    pub params: Vec<AbiParam>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DecodedValue {
    Uint(U256),
    Int(I256),
    Bool(bool),
    Address(Address),
    String(String),
    Bytes(Bytes),
    Sequence(Vec<DecodedValue>),
    TopicHash(B256),
}

impl DecodedValue {
    #[must_use]
    pub fn canonical(&self) -> serde_json::Value {
        match self {
            Self::Uint(value) => serde_json::Value::String(value.to_string()),
            Self::Int(value) => serde_json::Value::String(value.to_string()),
            Self::Bool(value) => serde_json::Value::Bool(*value),
            Self::Address(value) => serde_json::Value::String(format!("{value:#x}")),
            Self::String(value) => serde_json::Value::String(value.clone()),
            Self::Bytes(value) => serde_json::Value::String(alloy::hex::encode_prefixed(value)),
            Self::Sequence(values) => {
                serde_json::Value::Array(values.iter().map(Self::canonical).collect())
            }
            Self::TopicHash(hash) => serde_json::json!({ "topic_hash": hash }),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BlockTransaction {
    pub transaction_index: u64,
    pub hash: B256,
    pub from: Address,
    pub to: Option<Address>,
    pub value: U256,
    pub input: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct BlockRef {
    pub chain: Chain,
    pub number: BlockNumber,
    pub hash: B256,
    pub parent_hash: B256,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[error("finalized hash conflict at block {number}: expected {expected}, observed {observed}")]
pub struct CheckpointMismatch {
    pub chain: Chain,
    pub number: BlockNumber,
    pub expected: B256,
    pub observed: B256,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChainAnchor {
    pub genesis_hash: B256,
    pub checkpoint_number: BlockNumber,
    pub checkpoint_hash: B256,
}

#[derive(Debug, Clone)]
pub struct SourceBlock {
    pub transaction_count: usize,
    pub hash: B256,
    pub parent_hash: B256,
    pub number: BlockNumber,
    pub timestamp: u64,
    pub transactions: Vec<BlockTransaction>,
}

impl SourceBlock {
    #[must_use]
    pub const fn block_ref(&self, chain: Chain) -> BlockRef {
        BlockRef { chain, number: self.number, hash: self.hash, parent_hash: self.parent_hash }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionOutcome {
    pub transaction_index: u64,
    pub transaction_hash: TxHash,
    pub succeeded: bool,
}

#[derive(Debug, Clone)]
pub struct DecodedCall {
    pub block_hash: B256,
    pub transaction_index: u64,
    pub monitor_id: MonitorId,
    pub block_number: BlockNumber,
    pub transaction_hash: TxHash,
    pub from: Address,
    pub to: Address,
    pub params: Vec<DecodedValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceLog {
    pub transaction_index: u64,
    pub block_hash: B256,
    pub block_number: Option<BlockNumber>,
    pub transaction_hash: Option<B256>,
    pub log_index: Option<u64>,
    pub address: Address,
    pub topics: Vec<B256>,
    pub data: Bytes,
    pub removed: bool,
}

#[derive(Debug, Clone)]
pub struct DecodedEvent {
    pub emitter: Address,
    pub block_hash: B256,
    pub transaction_index: u64,
    pub monitor_id: MonitorId,
    pub block_number: BlockNumber,
    pub transaction_hash: B256,
    pub log_index: u64,
    pub params: Vec<DecodedValue>,
}

#[derive(Debug, Clone)]
pub enum DecodedResult {
    AddressActivity(crate::activity::ActivityRecord),
    Call(DecodedCall),
    Event(DecodedEvent),
}

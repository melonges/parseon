use std::fmt;
use std::num::NonZeroU64;

pub use alloy::primitives::{Address, B256, BlockNumber, Bytes, ChainId, Selector, TxHash};
use alloy::primitives::{I256, U256};
pub use url::Url;

use crate::abi::AbiParam;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
}

#[derive(Debug, Clone)]
pub struct BlockTransaction {
    pub hash: B256,
    pub from: Address,
    pub to: Address,
    pub input: Bytes,
}

#[derive(Debug, Clone)]
pub struct SourceBlock {
    pub number: BlockNumber,
    pub transactions: Vec<BlockTransaction>,
}

#[derive(Debug, Clone)]
pub struct ExecutionOutcome {
    pub transaction_hash: TxHash,
    pub succeeded: bool,
}

#[derive(Debug, Clone)]
pub struct DecodedCall {
    pub monitor_id: MonitorId,
    pub block_number: BlockNumber,
    pub transaction_hash: TxHash,
    pub from: Address,
    pub to: Address,
    pub params: Vec<DecodedValue>,
}

#[derive(Debug, Clone)]
pub struct SourceLog {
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
    pub monitor_id: MonitorId,
    pub block_number: BlockNumber,
    pub transaction_hash: B256,
    pub log_index: u64,
    pub params: Vec<DecodedValue>,
}

#[derive(Debug, Clone)]
pub enum DecodedResult {
    Call(DecodedCall),
    Event(DecodedEvent),
}

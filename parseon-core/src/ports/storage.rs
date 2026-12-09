use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::abi::AbiParam;
use crate::filter::FilterDefinition;
use crate::monitor::Monitor;
use crate::{BlockNumber, Chain, DecodedResult, DecodedValue, MonitorId, Target, TxHash, Url};

#[derive(Debug, Clone)]
pub struct BlockCommit {
    pub chain: Chain,
    pub block_number: BlockNumber,
    pub monitors: Vec<Arc<Monitor>>,
    pub results: Vec<DecodedResult>,
}

#[async_trait]
pub trait IndexStorage: Send + Sync {
    async fn load_monitors(&self, chain: Chain) -> anyhow::Result<Vec<Monitor>>;

    async fn commit_block(&self, commit: &BlockCommit) -> anyhow::Result<()>;
}

#[derive(Clone, PartialEq, Eq)]
pub struct RegisteredChain {
    pub chain: Chain,
    pub rpc_url: Url,
    pub enabled: bool,
}

#[async_trait]
pub trait ChainRepository: Send + Sync {
    async fn list_registered_chains(&self) -> anyhow::Result<Vec<RegisteredChain>>;
    async fn create_chain(&self, chain: NewChain) -> anyhow::Result<ChainRecord>;
    async fn list_chains(&self) -> anyhow::Result<Vec<ChainRecord>>;
    async fn get_chain(&self, chain: Chain) -> anyhow::Result<ChainRecord>;
    async fn update_chain(&self, chain: Chain, update: ChainUpdate) -> anyhow::Result<ChainRecord>;
    async fn delete_chain(&self, chain: Chain) -> anyhow::Result<()>;
}

#[derive(Debug, Clone)]
pub struct NewChain {
    pub chain: Chain,
    pub rpc_url: Url,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub struct ChainUpdate {
    pub rpc_url: Option<Url>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct ChainRecord {
    pub chain: Chain,
    pub rpc_url: Url,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MonitorKind {
    Call,
    Event,
}

impl MonitorKind {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Call => "call",
            Self::Event => "event",
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewMonitor {
    pub chain: Chain,
    pub target: Target,
    pub start_block: BlockNumber,
    pub end_block: Option<BlockNumber>,
    pub filter: Option<FilterDefinition>,
}

#[derive(Debug, Clone)]
pub struct MonitorRecord {
    pub id: MonitorId,
    pub chain: Chain,
    pub target: Target,
    pub start_block: BlockNumber,
    pub end_block: Option<BlockNumber>,
    pub cursor: Option<BlockNumber>,
    pub completed: bool,
    pub enabled: bool,
    pub filter: Option<FilterDefinition>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum ResultRecord {
    Call { tx_hash: TxHash, block_number: BlockNumber, params: serde_json::Value },
    Event { tx_hash: TxHash, log_index: u64, block_number: BlockNumber, params: serde_json::Value },
}

#[async_trait]
pub trait MonitorRepository: Send + Sync {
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
            .map(|(param, value)| {
                let value = match value {
                    DecodedValue::Uint(value) => serde_json::Value::String(value.to_string()),
                    DecodedValue::Int(value) => serde_json::Value::String(value.to_string()),
                    DecodedValue::Bool(value) => serde_json::Value::Bool(*value),
                    DecodedValue::Address(value) => {
                        serde_json::Value::String(format!("{value:#x}"))
                    }
                    DecodedValue::String(value) => serde_json::Value::String(value.clone()),
                    DecodedValue::Bytes(value) => {
                        serde_json::Value::String(format!("0x{}", alloy::hex::encode(value)))
                    }
                };
                (param.name.clone(), value)
            })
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

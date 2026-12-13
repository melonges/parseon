use crate::filter::{FilterExpression, FilterSample};
use crate::{Address, BlockNumber, ChainId, Url};

#[derive(Debug, Clone)]
pub struct CreateChain {
    pub rpc_url: Url,
    pub enabled: bool,
}

#[derive(Debug, Clone, Default)]
pub struct UpdateChain {
    pub rpc_url: Option<Url>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct CreateMonitor {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activation: Option<crate::monitor::Activation>,
    pub decode_policy: crate::monitor::DecodePolicy,
    pub chain_id: ChainId,
    pub address: Address,
    pub signature: Option<String>,
    pub start_block: Option<BlockNumber>,
    pub end_block: Option<BlockNumber>,
    pub filter: Option<FilterExpression>,
}

#[derive(Debug, Clone)]
pub struct PreviewFilter {
    pub signature: Option<String>,
    pub filter: FilterExpression,
    pub sample: FilterSample,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageLimit(u16);

impl PageLimit {
    #[must_use]
    pub fn new(value: u64) -> Self {
        Self(value.clamp(1, 200) as u16)
    }

    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResultPosition {
    pub block_number: u64,
    pub index: i64,
    pub tx_hash: crate::TxHash,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ResultOperator {
    #[default]
    Eq,
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Debug, Clone)]
pub struct ResultFilter {
    pub index: usize,
    pub op: ResultOperator,
    pub value: serde_json::Value,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResultBounds {
    pub from_block: Option<u64>,
    pub to_block: Option<u64>,
    pub field: Option<String>,
    pub op: Option<ResultOperator>,
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_hash: Option<crate::TxHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_filter: Option<FilterExpression>,
}

#[derive(Debug, Clone)]
pub struct ResultQuery {
    pub limit: PageLimit,
    pub from_block: u64,
    pub to_block: u64,
    pub after: Option<ResultPosition>,
    pub filter: Option<ResultFilter>,
    pub tx_hash: Option<crate::TxHash>,
}

#[cfg(test)]
mod tests {
    use super::PageLimit;

    #[test]
    fn page_limit_is_always_bounded() {
        assert_eq!(PageLimit::new(0).get(), 1);
        assert_eq!(PageLimit::new(50).get(), 50);
        assert_eq!(PageLimit::new(u64::MAX).get(), 200);
    }
}

use std::collections::{BTreeMap, BTreeSet, HashSet};

use alloy::primitives::U256;
use alloy::sol_types::SolEvent;
use alloy::sol_types::SolValue;
use anyhow::Context;
use serde::{Deserialize, Serialize};

use crate::filter::{FilterContext, FilterError};
use crate::monitor::{ActivationPosition, Monitor};
use crate::ports::BlockSource;
use crate::worker::budget::{Budget, log_bytes};
use crate::{
    Address, B256, BlockRef, BlockTransaction, Bytes, DecodedResult, ExecutionOutcome, MonitorId,
    SourceBlock, SourceLog, Target, TxHash,
};

alloy::sol! {
    event Transfer(address,address,uint256);
    event Approval(address,address,uint256);
    event ApprovalForAll(address,address,bool);
    event TransferSingle(address,address,address,uint256,uint256);
    event TransferBatch(address,address,address,uint256[],uint256[]);
}

pub const TOKEN_EVENT_TOPICS: [B256; 5] = [
    Transfer::SIGNATURE_HASH,
    Approval::SIGNATURE_HASH,
    ApprovalForAll::SIGNATURE_HASH,
    TransferSingle::SIGNATURE_HASH,
    TransferBatch::SIGNATURE_HASH,
];

#[derive(Debug, Clone)]
pub struct SourceReceipt {
    pub outcome: ExecutionOutcome,
    pub contract_address: Option<Address>,
    pub logs: Vec<SourceLog>,
}

pub(crate) async fn receipts(
    source: &dyn BlockSource,
    block: &SourceBlock,
    reference: BlockRef,
) -> anyhow::Result<Vec<SourceReceipt>> {
    let mut receipts = source.fetch_complete_receipts(reference, block).await?;
    anyhow::ensure!(
        receipts.len() == block.transaction_count && receipts.len() == block.transactions.len(),
        "incomplete receipt set at block {}",
        block.number
    );
    receipts.sort_unstable_by_key(|r| r.outcome.transaction_index);
    let mut next_log = 0;
    let mut hashes = HashSet::with_capacity(receipts.len());
    for (index, (tx, receipt)) in block.transactions.iter().zip(&mut receipts).enumerate() {
        anyhow::ensure!(
            tx.transaction_index == u64::try_from(index)?
                && receipt.outcome.transaction_index == tx.transaction_index
                && receipt.outcome.transaction_hash == tx.hash
                && hashes.insert(tx.hash),
            "receipt transaction identity mismatch at block {}",
            block.number
        );
        if tx.to.is_none() && receipt.outcome.succeeded {
            anyhow::ensure!(
                receipt.contract_address.is_some(),
                "successful deployment is missing its contract address"
            );
        }
        receipt.logs.sort_unstable_by_key(|log| log.log_index);
        for log in &receipt.logs {
            anyhow::ensure!(
                !log.removed
                    && log.block_number == Some(block.number)
                    && log.block_hash == block.hash
                    && log.transaction_hash == Some(tx.hash)
                    && log.transaction_index == tx.transaction_index
                    && log.log_index == Some(next_log),
                "receipt log identity mismatch at block {}",
                block.number
            );
            next_log += 1;
        }
    }
    Ok(receipts)
}

#[derive(Debug, Clone)]
pub struct ActivityRecord {
    pub monitor_id: MonitorId,
    pub block_number: u64,
    pub block_hash: B256,
    pub transaction_index: u64,
    pub transaction_hash: TxHash,
    pub activity: AddressActivity,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddressActivity {
    pub from: Address,
    pub to: Option<Address>,
    pub value_wei: String,
    pub succeeded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_timestamp: Option<u64>,
    pub roles: BTreeSet<Role>,
    pub logs: Vec<ActivityLog>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Sender,
    Recipient,
    CreatedContract,
    Emitter,
    TokenFrom,
    TokenTo,
    TokenOwner,
    TokenSpender,
    TokenApproved,
    TokenOperator,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivityLog {
    pub log_index: u64,
    pub emitter: Address,
    pub topics: Vec<B256>,
    pub data: Bytes,
    pub roles: BTreeSet<Role>,
    pub token: Option<TokenEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenEvent {
    pub standard: String,
    pub event: String,
    pub participants: BTreeMap<Role, Address>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub token_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approved: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivityCriteria {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub succeeded: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<Role>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_value_wei: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_value_wei: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_log: Option<TokenLogCriteria>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenLogCriteria {
    pub contract: Address,
    pub event: String,
    pub role: Role,
}

#[derive(Debug, Clone)]
pub struct ActivityFilter {
    succeeded: Option<bool>,
    role: Option<Role>,
    min: Option<U256>,
    max: Option<U256>,
    token_log: Option<TokenLogCriteria>,
}

impl ActivityFilter {
    pub(crate) fn prepare(
        mut criteria: ActivityCriteria,
        path: &str,
    ) -> Result<(ActivityCriteria, Self), FilterError> {
        let min = criteria
            .min_value_wei
            .as_ref()
            .map(|value| parse_wei(value, &format!("{path}/min_value_wei")))
            .transpose()?;
        let max = criteria
            .max_value_wei
            .as_ref()
            .map(|value| parse_wei(value, &format!("{path}/max_value_wei")))
            .transpose()?;
        if min.zip(max).is_some_and(|(min, max)| min > max) {
            return Err(FilterError::at(path, "min_value_wei exceeds max_value_wei"));
        }
        if let Some(log) = &criteria.token_log {
            use Role::{
                TokenApproved, TokenFrom, TokenOperator, TokenOwner, TokenSpender, TokenTo,
            };
            let valid = match log.event.as_str() {
                "Transfer" => matches!(log.role, TokenFrom | TokenTo),
                "TransferSingle" | "TransferBatch" => {
                    matches!(log.role, TokenFrom | TokenTo | TokenOperator)
                }
                "Approval" => matches!(log.role, TokenOwner | TokenSpender | TokenApproved),
                "ApprovalForAll" => matches!(log.role, TokenOwner | TokenOperator),
                _ => false,
            };
            if !valid {
                return Err(FilterError::at(path, "unsupported token event and participant role"));
            }
        }
        if criteria.succeeded.is_none()
            && criteria.role.is_none()
            && min.is_none()
            && max.is_none()
            && criteria.token_log.is_none()
        {
            return Err(FilterError::at(path, "provide at least one activity condition"));
        }
        criteria.min_value_wei = min.map(|value| value.to_string());
        criteria.max_value_wei = max.map(|value| value.to_string());
        let filter = Self {
            succeeded: criteria.succeeded,
            role: criteria.role,
            min,
            max,
            token_log: criteria.token_log.clone(),
        };
        Ok((criteria, filter))
    }

    pub(crate) fn matches(
        &self,
        address: Address,
        activity: &AddressActivity,
    ) -> Result<bool, FilterError> {
        if self.succeeded.is_some_and(|value| value != activity.succeeded)
            || self.role.is_some_and(|role| !activity.roles.contains(&role))
        {
            return Ok(false);
        }
        if self.min.is_some() || self.max.is_some() {
            let value = parse_wei(&activity.value_wei, "/sample/value_wei")?;
            if self.min.is_some_and(|min| value < min) || self.max.is_some_and(|max| value > max) {
                return Ok(false);
            }
        }
        Ok(self.token_log.as_ref().is_none_or(|wanted| {
            activity.logs.iter().any(|log| {
                log.emitter == wanted.contract
                    && log.token.as_ref().is_some_and(|token| {
                        token.event == wanted.event
                            && token.participants.get(&wanted.role) == Some(&address)
                    })
            })
        }))
    }
}

pub(crate) fn parse_wei(value: &str, path: &str) -> Result<U256, FilterError> {
    let invalid = || FilterError::at(path, "expected an unsigned 256-bit decimal wei value");
    if value.is_empty() || value.len() > 78 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    U256::from_str_radix(value, 10).map_err(|_| invalid())
}

fn participant(word: &B256) -> Option<Address> {
    word[..12].iter().all(|&b| b == 0).then(|| Address::from_slice(&word[12..]))
}

fn token_event(log: &SourceLog) -> Option<TokenEvent> {
    use Role::{TokenApproved, TokenFrom, TokenOperator, TokenOwner, TokenSpender, TokenTo};
    let (signature, topics) = log.topics.split_first()?;
    let transfer = *signature == Transfer::SIGNATURE_HASH;
    let approval = *signature == Approval::SIGNATURE_HASH;
    let mut token_ids = Vec::new();
    let mut values = Vec::new();
    let mut approved = None;
    let (standard, event, roles): (_, _, &[Role]) = if transfer || approval {
        let standard = match (topics, log.data.len()) {
            ([_, _], 32) => {
                values.push(U256::from_be_slice(&log.data).to_string());
                "erc20"
            }
            ([_, _, id], 0) => {
                token_ids.push(U256::from_be_bytes(id.0).to_string());
                "erc721"
            }
            _ => return None,
        };
        if transfer {
            (standard, "Transfer", &[TokenFrom, TokenTo])
        } else if standard == "erc20" {
            (standard, "Approval", &[TokenOwner, TokenSpender])
        } else {
            (standard, "Approval", &[TokenOwner, TokenApproved])
        }
    } else if *signature == ApprovalForAll::SIGNATURE_HASH
        && topics.len() == 2
        && log.data.len() == 32
    {
        approved = Some(bool::abi_decode_validate(&log.data).ok()?);
        if approved?.abi_encode().as_slice() != log.data.as_ref() {
            return None;
        }
        ("erc721_or_erc1155", "ApprovalForAll", &[TokenOwner, TokenOperator])
    } else if *signature == TransferSingle::SIGNATURE_HASH
        && topics.len() == 3
        && log.data.len() == 64
    {
        token_ids.push(U256::from_be_slice(&log.data[..32]).to_string());
        values.push(U256::from_be_slice(&log.data[32..]).to_string());
        ("erc1155", "TransferSingle", &[TokenOperator, TokenFrom, TokenTo])
    } else if *signature == TransferBatch::SIGNATURE_HASH && topics.len() == 3 {
        let batch = <(Vec<U256>, Vec<U256>)>::abi_decode_params_validate(&log.data).ok()?;
        if batch.0.len() != batch.1.len()
            || batch.abi_encode_params().as_slice() != log.data.as_ref()
        {
            return None;
        }
        token_ids = batch.0.iter().map(ToString::to_string).collect();
        values = batch.1.iter().map(ToString::to_string).collect();
        ("erc1155", "TransferBatch", &[TokenOperator, TokenFrom, TokenTo])
    } else {
        return None;
    };
    let participants = roles
        .iter()
        .zip(topics)
        .map(|(&role, word)| Some((role, participant(word)?)))
        .collect::<Option<_>>()?;
    Some(TokenEvent {
        standard: standard.into(),
        event: event.into(),
        participants,
        token_ids,
        values,
        approved,
    })
}

#[derive(Default)]
struct Matches {
    roles: BTreeSet<Role>,
    logs: Vec<ActivityLog>,
}

fn match_transaction(
    tx: &BlockTransaction,
    receipt: &SourceReceipt,
    targets: &BTreeMap<Address, Vec<&Monitor>>,
    budget: &mut Budget,
) -> anyhow::Result<BTreeMap<Address, Matches>> {
    let mut matches = BTreeMap::<Address, Matches>::new();
    let deployment = (tx.to.is_none() && receipt.outcome.succeeded)
        .then_some(receipt.contract_address)
        .flatten();
    for (address, role) in [
        (Some(tx.from), Role::Sender),
        (tx.to, Role::Recipient),
        (deployment, Role::CreatedContract),
    ] {
        if let Some(address) = address.filter(|a| targets.contains_key(a)) {
            matches.entry(address).or_default().roles.insert(role);
        }
    }
    for log in &receipt.logs {
        budget.take(log_bytes(log))?;
        let token = token_event(log);
        let mut roles = BTreeMap::<Address, BTreeSet<Role>>::new();
        if targets.contains_key(&log.address) {
            roles.entry(log.address).or_default().insert(Role::Emitter);
        }
        if let Some(token) = &token {
            for (&role, &address) in &token.participants {
                if targets.contains_key(&address) {
                    roles.entry(address).or_default().insert(role);
                }
            }
        }
        for (address, roles) in roles {
            let entry = matches.entry(address).or_default();
            entry.roles.extend(&roles);
            entry.logs.push(ActivityLog {
                log_index: log.log_index.context("missing receipt log index")?,
                emitter: log.address,
                topics: log.topics.clone(),
                data: log.data.clone(),
                roles,
                token: token.clone(),
            });
        }
    }
    Ok(matches)
}

pub(crate) fn decode<'a>(
    block: &SourceBlock,
    receipts: &[SourceReceipt],
    monitors: impl Iterator<Item = &'a Monitor>,
    budget: &mut Budget,
) -> anyhow::Result<Vec<DecodedResult>> {
    let mut targets = BTreeMap::<Address, Vec<&Monitor>>::new();
    for monitor in monitors {
        if let Target::AddressActivity(address) = *monitor.target {
            targets.entry(address).or_default().push(monitor);
        }
    }
    let mut results = Vec::new();
    for (tx, receipt) in block.transactions.iter().zip(receipts) {
        let position = ActivationPosition {
            block_number: block.number,
            transaction_index: tx.transaction_index,
            log_index: None,
        };
        for (address, matched) in match_transaction(tx, receipt, &targets, budget)? {
            let activity = AddressActivity {
                from: tx.from,
                to: tx.to,
                value_wei: tx.value.to_string(),
                succeeded: receipt.outcome.succeeded,
                block_timestamp: Some(block.timestamp),
                roles: matched.roles,
                logs: matched.logs,
            };
            let size =
                serde_json::to_vec(&activity)?.len().saturating_add(size_of::<ActivityRecord>());
            for monitor in &targets[&address] {
                if monitor.activation.contains(position)
                    && monitor.filter.evaluate(FilterContext::Activity {
                        address,
                        block_number: block.number,
                        tx_hash: tx.hash,
                        activity: &activity,
                    })?
                {
                    budget.take(size)?;
                    results.push(DecodedResult::AddressActivity(ActivityRecord {
                        monitor_id: monitor.id,
                        block_number: block.number,
                        block_hash: block.hash,
                        transaction_index: tx.transaction_index,
                        transaction_hash: tx.hash,
                        activity: activity.clone(),
                    }));
                }
            }
        }
    }
    Ok(results)
}

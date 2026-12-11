use std::collections::{BTreeMap, BTreeSet, HashSet};

use alloy::primitives::U256;
use alloy::sol_types::SolEvent;
use alloy::sol_types::SolValue;
use anyhow::Context;
use serde::{Deserialize, Serialize};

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
                roles: matched.roles,
                logs: matched.logs,
            };
            let size =
                serde_json::to_vec(&activity)?.len().saturating_add(size_of::<ActivityRecord>());
            for monitor in &targets[&address] {
                if monitor.activation.contains(position) {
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

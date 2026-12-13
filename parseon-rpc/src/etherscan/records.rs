use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, ensure};
use parseon_core::ports::LogTarget;
use parseon_core::{Address, B256, Bytes, SourceLog};
use serde::Deserialize;
use serde_json::Value;

pub(super) fn quantity(value: &Value) -> anyhow::Result<u64> {
    if let Some(number) = value.as_u64() {
        return Ok(number);
    }
    let text = value.as_str().context("missing Etherscan quantity")?;
    if let Some(hex) = text.strip_prefix("0x") {
        ensure!(hex.bytes().all(|b| b.is_ascii_hexdigit()), "invalid Etherscan hex");
        return Ok(if hex.is_empty() { 0 } else { u64::from_str_radix(hex, 16)? });
    }
    ensure!(text.bytes().all(|b| b.is_ascii_digit()), "invalid Etherscan quantity");
    Ok(text.parse()?)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExplorerLog {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
    block_hash: B256,
    transaction_hash: B256,
    transaction_index: Value,
    log_index: Value,
    #[serde(default)]
    removed: bool,
}

pub(super) fn log(row: Value, number: u64, target: LogTarget) -> anyhow::Result<SourceLog> {
    let log: ExplorerLog =
        serde_json::from_value(row).map_err(|_| anyhow::anyhow!("invalid Etherscan log"))?;
    ensure!(
        !log.removed
            && log.address == target.address()
            && log.topics.first() == Some(&target.topic0())
            && log.topics.len() <= 4
            && target.indexed.matches(&log.topics),
        "unexpected Etherscan log"
    );
    Ok(SourceLog {
        block_number: Some(number),
        block_hash: log.block_hash,
        transaction_index: quantity(&log.transaction_index)?,
        transaction_hash: Some(log.transaction_hash),
        log_index: Some(quantity(&log.log_index)?),
        address: log.address,
        topics: log.topics,
        data: log.data,
        removed: false,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub(crate) number: u64,
    pub(crate) hash: B256,
    pub(crate) index: Option<u64>,
    pub(crate) block_hash: Option<B256>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountRow {
    hash: B256,
    block_hash: Option<B256>,
    transaction_index: Option<Value>,
}

pub(super) fn candidate(
    row: Value,
    number: u64,
    address: Address,
    transfer: bool,
) -> anyhow::Result<Candidate> {
    let matches =
        |field: &str| row[field].as_str().and_then(|v| v.parse::<Address>().ok()) == Some(address);
    ensure!(
        matches("from") || matches("to") || (!transfer && matches("contractAddress")),
        "unrelated Etherscan account row"
    );
    let tx: AccountRow = serde_json::from_value(row)
        .map_err(|_| anyhow::anyhow!("invalid Etherscan transaction"))?;
    ensure!(
        transfer || (tx.block_hash.is_some() && tx.transaction_index.is_some()),
        "incomplete Etherscan transaction identity"
    );
    Ok(Candidate {
        number,
        hash: tx.hash,
        index: tx.transaction_index.as_ref().map(quantity).transpose()?,
        block_hash: tx.block_hash,
    })
}

pub(super) fn check_positions(rows: &[Candidate], transfers: bool) -> anyhow::Result<()> {
    let mut previous = None;
    let mut seen = BTreeSet::new();
    for row in rows {
        if !transfers {
            ensure!(seen.insert(row.hash), "repeated Etherscan transaction");
        }
        if let Some(index) = row.index {
            let position = (row.number, index);
            if let Some((last, hash)) = previous {
                ensure!(
                    position > last || (transfers && position == last && hash == row.hash),
                    "Etherscan transaction positions repeated or unordered"
                );
            }
            previous = Some((position, row.hash));
        }
    }
    Ok(())
}

pub(super) fn unique(rows: Vec<Candidate>) -> anyhow::Result<Vec<Candidate>> {
    let mut distinct = BTreeMap::<B256, Candidate>::new();
    for row in rows {
        if let Some(old) = distinct.get_mut(&row.hash) {
            ensure!(
                old.number == row.number
                    && old.index.zip(row.index).is_none_or(|(a, b)| a == b)
                    && old.block_hash.zip(row.block_hash).is_none_or(|(a, b)| a == b),
                "inconsistent Etherscan candidate metadata"
            );
            old.index = old.index.or(row.index);
            old.block_hash = old.block_hash.or(row.block_hash);
        } else {
            distinct.insert(row.hash, row);
        }
    }
    let mut result: Vec<_> = distinct.into_values().collect();
    result.sort_unstable_by_key(|row| (row.number, row.index));
    check_positions(&result, true)?;
    Ok(result)
}

use alloy::consensus::{Transaction, TxReceipt};
use alloy::eips::BlockNumberOrTag;
use alloy::network::primitives::BlockTransactionsKind;
use alloy::network::{BlockResponse, ReceiptResponse, TransactionResponse};
use alloy::providers::Provider;
use alloy_rpc_types_any::AnyTransactionReceipt;
use anyhow::Context;

use alloy::rpc::types::Filter;
use parseon_core::activity::SourceReceipt;
use parseon_core::{BlockRef, BlockTransaction, ExecutionOutcome, SourceBlock, SourceLog, TxHash};

use crate::provider::HttpProvider;

pub(crate) type ReceiptDecoder<T> = fn(&AnyTransactionReceipt, BlockRef) -> anyhow::Result<T>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum BlockReceiptsResponseError {
    #[error("block receipts response missing for block {0}")]
    MissingBlock(u64),
    #[error("block receipts response is incomplete for block {0}")]
    Incomplete(u64),
    #[error("block receipts response is missing transaction {0}")]
    MissingTransaction(TxHash),
}

pub(crate) async fn fetch_block(
    provider: &HttpProvider,
    block_number: u64,
) -> anyhow::Result<SourceBlock> {
    let block = provider
        .get_block_by_number(BlockNumberOrTag::Number(block_number))
        .kind(BlockTransactionsKind::Full)
        .await?
        .with_context(|| format!("block {block_number} not found"))?;
    anyhow::ensure!(
        block.header().number == block_number,
        "block source returned block {} for request {block_number}",
        block.header().number
    );
    let hash = block.header().hash;
    let parent_hash = block.header().parent_hash;
    let timestamp = block.header().timestamp;
    let transactions = block
        .try_into_transactions()
        .map_err(|_| anyhow::anyhow!("block {block_number} did not contain full transactions"))?;

    let transaction_count = transactions.len();
    let mut out = Vec::with_capacity(transaction_count);
    for (index, tx) in transactions.into_iter().enumerate() {
        let transaction_index = u64::try_from(index)?;
        anyhow::ensure!(
            tx.block_hash() == Some(hash)
                && tx.block_number() == Some(block_number)
                && tx.transaction_index() == Some(transaction_index),
            "transaction {} does not belong to block {block_number} at position {index}",
            tx.tx_hash()
        );
        out.push(BlockTransaction {
            transaction_index,
            hash: tx.tx_hash(),
            from: tx.from(),
            to: tx.to(),
            value: tx.value(),
            input: tx.input().clone(),
        });
    }

    Ok(SourceBlock {
        transaction_count,
        hash,
        parent_hash,
        number: block_number,
        timestamp,
        transactions: out,
    })
}

pub(crate) async fn fetch_logs(
    provider: &HttpProvider,
    filter: &Filter,
) -> anyhow::Result<Vec<SourceLog>> {
    provider.get_logs(filter).await?.into_iter().map(normalize_log).collect()
}

fn normalize_log(log: alloy::rpc::types::Log) -> anyhow::Result<SourceLog> {
    let address = log.inner.address;
    let (topics, data) = log.inner.data.split();
    Ok(SourceLog {
        block_hash: log.block_hash.context("finalized log is missing block hash")?,
        transaction_index: log
            .transaction_index
            .context("finalized log is missing transaction index")?,
        block_number: log.block_number,
        transaction_hash: log.transaction_hash,
        log_index: log.log_index,
        address,
        topics,
        data,
        removed: log.removed,
    })
}

pub(crate) async fn logs_from_receipts(
    provider: &HttpProvider,
    height: u64,
    filter: &Filter,
    pinned: Option<BlockRef>,
) -> anyhow::Result<Vec<SourceLog>> {
    let block = provider
        .get_block_by_number(height.into())
        .await?
        .context("missing receipt reconciliation header")?;
    anyhow::ensure!(block.header().number == height, "receipt reconciliation height mismatch");
    if let Some(expected) = pinned {
        expected.verify_observation(BlockRef {
            chain: expected.chain,
            number: height,
            hash: block.header().hash,
            parent_hash: block.header().parent_hash,
        })?;
    }
    let hashes: Vec<_> = block.transactions().hashes().collect();
    let mut receipts =
        provider.get_block_receipts(height.into()).await?.context("missing block receipts")?;
    anyhow::ensure!(hashes.len() == receipts.len(), "incomplete block receipt set");
    receipts.sort_unstable_by_key(ReceiptResponse::transaction_index);
    let mut logs = Vec::new();
    let mut next_log = 0;
    for (index, (receipt, hash)) in receipts.into_iter().zip(hashes).enumerate() {
        let index = Some(u64::try_from(index)?);
        anyhow::ensure!(
            receipt.block_number() == Some(height)
                && receipt.block_hash() == Some(block.header().hash)
                && receipt.transaction_hash() == hash
                && receipt.transaction_index() == index,
            "receipt identity mismatch"
        );
        for log in receipt.logs() {
            anyhow::ensure!(
                log.block_number == Some(height)
                    && log.block_hash == Some(block.header().hash)
                    && log.transaction_hash == Some(hash)
                    && log.transaction_index == index
                    && log.log_index == Some(next_log)
                    && !log.removed,
                "receipt log identity mismatch"
            );
            next_log += 1;
            if filter.matches(&log.inner) {
                logs.push(normalize_log(log.clone())?);
            }
        }
    }
    Ok(logs)
}

pub(crate) fn activity_receipt(
    receipt: &AnyTransactionReceipt,
    block: BlockRef,
) -> anyhow::Result<SourceReceipt> {
    anyhow::ensure!(
        receipt.0.inner.inner.status_or_post_state().is_eip658(),
        "receipt lacks an execution status"
    );
    Ok(SourceReceipt {
        outcome: receipt_outcome(receipt, block)?,
        contract_address: receipt.contract_address(),
        logs: receipt.logs().iter().cloned().map(normalize_log).collect::<anyhow::Result<_>>()?,
    })
}

pub(crate) async fn fetch_receipt<T>(
    provider: &HttpProvider,
    transaction_hash: TxHash,
    block: BlockRef,
    decode: ReceiptDecoder<T>,
) -> anyhow::Result<T> {
    let receipt = provider.get_transaction_receipt(transaction_hash).await?;
    decode(receipt_for_hash(transaction_hash, receipt.as_ref())?, block)
}

fn receipt_for_hash(
    transaction_hash: TxHash,
    receipt: Option<&AnyTransactionReceipt>,
) -> anyhow::Result<&AnyTransactionReceipt> {
    let receipt = receipt.with_context(|| format!("receipt for {transaction_hash} not found"))?;
    anyhow::ensure!(
        receipt.transaction_hash() == transaction_hash,
        "receipt response hash does not match request {transaction_hash}"
    );
    Ok(receipt)
}

pub(crate) fn receipt_outcome(
    receipt: &AnyTransactionReceipt,
    block: BlockRef,
) -> anyhow::Result<ExecutionOutcome> {
    let transaction_hash = receipt.transaction_hash();
    anyhow::ensure!(
        receipt.block_number() == Some(block.number) && receipt.block_hash() == Some(block.hash),
        "receipt for {transaction_hash} does not belong to expected block {} ({})",
        block.number,
        block.hash
    );
    Ok(ExecutionOutcome {
        transaction_index: receipt
            .transaction_index()
            .context("receipt is missing transaction index")?,
        transaction_hash,
        succeeded: receipt.status(),
    })
}

pub(crate) async fn fetch_receipt_batch<T>(
    provider: &HttpProvider,
    block: BlockRef,
    transaction_hashes: &[TxHash],
    decode: ReceiptDecoder<T>,
) -> anyhow::Result<Vec<T>> {
    let mut batch = alloy::rpc::client::BatchRequest::new(provider.client());
    let waiters = transaction_hashes
        .iter()
        .map(|transaction_hash| {
            batch
                .add_call::<_, Option<AnyTransactionReceipt>>(
                    "eth_getTransactionReceipt",
                    &(*transaction_hash,),
                )
                .map_err(anyhow::Error::from)
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    batch.send().await?;

    let mut out = Vec::with_capacity(transaction_hashes.len());
    for (transaction_hash, waiter) in transaction_hashes.iter().copied().zip(waiters) {
        let receipt = waiter.await?;
        out.push(decode(receipt_for_hash(transaction_hash, receipt.as_ref())?, block)?);
    }
    Ok(out)
}

pub(crate) async fn fetch_block_receipts(
    provider: &HttpProvider,
    block: BlockRef,
    transaction_count: usize,
    transaction_hashes: &[TxHash],
) -> anyhow::Result<Vec<ExecutionOutcome>> {
    let block_number = block.number;
    let receipts = provider
        .get_block_receipts(BlockNumberOrTag::Number(block_number).into())
        .await?
        .ok_or(BlockReceiptsResponseError::MissingBlock(block_number))?;
    let mut positions = vec![false; transaction_count];
    let mut outcomes = std::collections::HashMap::with_capacity(receipts.len());
    for receipt in receipts {
        let hash = receipt.transaction_hash();
        let outcome = receipt_outcome(&receipt, block)?;
        let position = positions
            .get_mut(usize::try_from(outcome.transaction_index)?)
            .context("receipt index outside block")?;
        anyhow::ensure!(!std::mem::replace(position, true), "duplicate receipt position");
        anyhow::ensure!(outcomes.insert(hash, outcome).is_none(), "duplicate receipt for {hash}");
    }
    anyhow::ensure!(
        outcomes.len() == transaction_count,
        BlockReceiptsResponseError::Incomplete(block_number)
    );
    transaction_hashes
        .iter()
        .map(|hash| {
            outcomes
                .remove(hash)
                .ok_or_else(|| BlockReceiptsResponseError::MissingTransaction(*hash).into())
        })
        .collect()
}

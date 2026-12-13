use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::Context;

use super::PollContext;
use super::indexer::{self, MonitorIndex};
use super::scheduler::BlockPlan;
use crate::ports::{InFlightGuard, LogQuery};
use crate::{BlockNumber, BlockRef, Chain, DecodedResult, Selector, SourceLog, Target};

#[derive(Debug, thiserror::Error)]
#[error("receipts unavailable at block {}", boundary.number)]
pub(super) struct ReceiptHold {
    pub(super) boundary: BlockRef,
    pub(super) monitors: Vec<usize>,
}

pub(super) struct PreparedCalls {
    pub(super) boundary: BlockRef,
    pub(super) results: Vec<DecodedResult>,
    pub(super) rejections: Vec<crate::exception::FilterRejection>,
    pub(super) exceptions: Vec<crate::exception::DecodeException>,
}

pub(super) async fn prepare_calls(
    chain: Chain,
    plan: BlockPlan,
    monitor_index: &MonitorIndex,
    context: PollContext<'_>,
    mut budget: super::budget::Budget,
) -> anyhow::Result<PreparedCalls> {
    let PollContext { source, cache, telemetry, .. } = context;
    let _in_flight = InFlightGuard::new(telemetry, chain.id, "block");
    let reference = source.block_ref(chain, plan.block_number).await?;
    let block = if let Some(block) = cache.get(reference) {
        telemetry.record_cache(chain.id, true);
        block
    } else {
        telemetry.record_cache(chain.id, false);
        let block = Arc::new(source.fetch_block(plan.block_number).await?);
        reference.verify_observation(block.block_ref(chain))?;
        cache.put(chain, block.clone());
        block
    };
    let raw_bytes =
        block.transactions.iter().fold(std::mem::size_of::<crate::SourceBlock>(), |bytes, tx| {
            bytes
                .saturating_add(std::mem::size_of::<crate::BlockTransaction>())
                .saturating_add(tx.input.len())
        });
    budget.take(raw_bytes)?;
    let candidates = block
        .transactions
        .iter()
        .enumerate()
        .filter_map(|(index, transaction)| {
            let selector =
                transaction.input.get(..4).and_then(|bytes| Selector::try_from(bytes).ok())?;
            monitor_index
                .has_call(plan.block_number, transaction.to?, selector, &plan.monitor_indices)
                .then_some(index)
        })
        .collect::<Vec<_>>();
    let hashes = candidates.iter().map(|index| block.transactions[*index].hash).collect::<Vec<_>>();
    let planned = || plan.monitor_indices.iter().map(|&i| monitor_index.monitors()[i].as_ref());
    let mut results = Vec::new();
    let outcomes = if planned().any(|m| matches!(*m.target, Target::AddressActivity(_))) {
        let receipts =
            crate::activity::receipts(source, &block, reference).await.map_err(|error| {
                error.context(ReceiptHold {
                    boundary: reference,
                    monitors: plan
                        .monitor_indices
                        .iter()
                        .copied()
                        .filter(|&i| {
                            matches!(
                                *monitor_index.monitors()[i].target,
                                Target::AddressActivity(_)
                            )
                        })
                        .collect(),
                })
            })?;
        results = crate::activity::decode(&block, &receipts, planned(), &mut budget)?;
        candidates.iter().map(|&i| receipts[i].outcome.clone()).collect()
    } else if hashes.is_empty() {
        Vec::new()
    } else {
        source
            .fetch_execution_outcomes(reference, block.transaction_count, &hashes)
            .await
            .with_context(|| {
                let targets: BTreeSet<_> = candidates
                    .iter()
                    .filter_map(|&i| {
                        let tx = &block.transactions[i];
                        Some((tx.to?, Selector::try_from(tx.input.get(..4)?).ok()?))
                    })
                    .collect();
                ReceiptHold {
                    boundary: reference,
                    monitors: plan
                        .monitor_indices
                        .iter()
                        .copied()
                        .filter(|&i| {
                            matches!(monitor_index.monitors()[i].target.as_ref(), Target::Call(target)
                                if targets.contains(&(target.address, target.selector)))
                        })
                        .collect(),
                }
            })?
    };
    let (calls, exceptions, rejections) = indexer::decode_calls(
        &mut budget,
        &block,
        monitor_index,
        &plan.monitor_indices,
        &candidates,
        outcomes,
    )?;
    results.extend(calls.into_iter().map(DecodedResult::Call));
    Ok(PreparedCalls { boundary: reference, results, exceptions, rejections })
}

pub(super) async fn fetch_logs(
    context: PollContext<'_>,
    query: LogQuery,
    mut budget: super::budget::Budget,
) -> anyhow::Result<BTreeMap<BlockNumber, Vec<SourceLog>>> {
    let range = query.range();
    let mut by_block = BTreeMap::<_, Vec<_>>::new();
    if !query.is_empty() {
        for log in context.source.fetch_logs(query).await? {
            budget.take(super::budget::log_bytes(&log))?;
            anyhow::ensure!(!log.removed, "removed log returned for finalized block range");
            let block_number =
                log.block_number.ok_or_else(|| anyhow::anyhow!("log is missing block number"))?;
            anyhow::ensure!(
                (range.start()..=range.end()).contains(&block_number),
                "log block number is outside the requested range"
            );
            by_block.entry(block_number).or_default().push(log);
        }
    }
    Ok(by_block)
}

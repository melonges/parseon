use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use futures_util::StreamExt;

use super::indexer::{self, MonitorIndex};
use super::scheduler::BlockPlan;
use super::{PollContext, WorkerConfig};
use crate::monitor::Monitor;
use crate::pipeline;
use crate::ports::{BlockRange, InFlightGuard, LogQuery, LogTarget};
use crate::{BlockNumber, Chain, DecodedResult, Selector, SourceLog, Target};

pub(super) struct PreparedBlock {
    pub(super) block_number: BlockNumber,
    pub(super) monitor_indices: Vec<usize>,
    pub(super) monitors: Vec<Arc<Monitor>>,
    pub(super) results: Vec<DecodedResult>,
}

pub(super) struct PreparedCalls {
    plan: BlockPlan,
    results: Vec<DecodedResult>,
}

pub(super) fn plan_windows(plans: Vec<BlockPlan>, max_blocks: NonZeroU64) -> Vec<Vec<BlockPlan>> {
    let max_blocks = usize::try_from(max_blocks.get()).unwrap_or(usize::MAX);
    let mut windows = Vec::<Vec<BlockPlan>>::new();
    for plan in plans {
        if let Some(window) = windows.last_mut()
            && window.len() < max_blocks
            && window.last().and_then(|last| last.block_number.checked_add(1))
                == Some(plan.block_number)
        {
            window.push(plan);
        } else {
            windows.push(vec![plan]);
        }
    }
    windows
}

pub(super) fn log_query(
    plans: &[BlockPlan],
    monitors: &MonitorIndex,
) -> anyhow::Result<Option<LogQuery>> {
    let Some((first, last)) = plans.first().zip(plans.last()) else { return Ok(None) };
    let mut targets = BTreeSet::new();
    for plan in plans {
        for monitor_index in &plan.monitor_indices {
            let monitor = monitors
                .monitor(*monitor_index)
                .ok_or_else(|| anyhow::anyhow!("block plan references unknown monitor"))?;
            if let Target::Event(target) = &monitor.target {
                targets.insert(LogTarget::new(target.address, target.topic0));
            }
        }
    }
    if targets.is_empty() {
        return Ok(None);
    }
    let range = BlockRange::new(first.block_number, last.block_number)
        .ok_or_else(|| anyhow::anyhow!("block plans are not ordered"))?;
    Ok(Some(LogQuery::new(range, targets.into_iter().collect())))
}

pub(super) async fn prepare_calls(
    chain: Chain,
    plan: BlockPlan,
    monitor_index: &MonitorIndex,
    context: PollContext<'_>,
) -> anyhow::Result<PreparedCalls> {
    let PollContext { source, cache, telemetry, .. } = context;
    let _in_flight = InFlightGuard::new(telemetry, chain.id, "block");
    let has_calls = plan.monitor_indices.iter().any(|index| {
        monitor_index
            .monitor(*index)
            .is_some_and(|monitor| matches!(&monitor.target, Target::Call(_)))
    });
    if !has_calls {
        return Ok(PreparedCalls { plan, results: Vec::new() });
    }
    let block = if let Some(block) = cache.get(chain, plan.block_number) {
        telemetry.record_cache(chain.id, true);
        block
    } else {
        telemetry.record_cache(chain.id, false);
        let block = Arc::new(source.fetch_block(plan.block_number).await?);
        cache.put(chain, block.clone());
        block
    };
    let candidates = block
        .transactions
        .iter()
        .enumerate()
        .filter_map(|(index, transaction)| {
            let selector =
                transaction.input.get(..4).and_then(|bytes| Selector::try_from(bytes).ok())?;
            monitor_index
                .has_call(plan.block_number, transaction.to, selector, &plan.monitor_indices)
                .then_some(index)
        })
        .collect::<Vec<_>>();
    let hashes = candidates.iter().map(|index| block.transactions[*index].hash).collect::<Vec<_>>();
    let outcomes = if hashes.is_empty() {
        Vec::new()
    } else {
        source.fetch_execution_outcomes(plan.block_number, &hashes).await?
    };
    let results =
        indexer::decode_calls(&block, monitor_index, &plan.monitor_indices, &candidates, outcomes)?
            .into_iter()
            .map(DecodedResult::Call)
            .collect();
    Ok(PreparedCalls { plan, results })
}

pub(super) async fn prepare_event_window(
    config: &WorkerConfig,
    context: PollContext<'_>,
    plans: Vec<BlockPlan>,
    query: LogQuery,
    monitor_index: &MonitorIndex,
) -> anyhow::Result<Vec<anyhow::Result<PreparedBlock>>> {
    let calls = async {
        let mut calls = Vec::with_capacity(plans.len());
        let mut prepared = pipeline::ordered(
            plans.into_iter().map(|plan| prepare_calls(config.chain, plan, monitor_index, context)),
            config.block_concurrency.get(),
        );
        while let Some(prepared) = prepared.next().await {
            calls.push(prepared);
        }
        Ok::<_, anyhow::Error>(calls)
    };
    let events = async move {
        let range = query.range();
        let mut by_block = BTreeMap::<_, Vec<_>>::new();
        for log in context.source.fetch_logs(query).await? {
            anyhow::ensure!(!log.removed, "removed log returned for finalized block range");
            let block_number =
                log.block_number.ok_or_else(|| anyhow::anyhow!("log is missing block number"))?;
            anyhow::ensure!(
                (range.start()..=range.end()).contains(&block_number),
                "log block number is outside the requested range"
            );
            by_block.entry(block_number).or_default().push(log);
        }
        Ok::<_, anyhow::Error>(by_block)
    };
    let (calls, mut logs) = tokio::try_join!(calls, events)?;
    Ok(calls
        .into_iter()
        .map(|prepared| {
            let prepared = prepared?;
            let block_number = prepared.plan.block_number;
            finish_prepared(prepared, monitor_index, logs.remove(&block_number).unwrap_or_default())
        })
        .collect::<Vec<anyhow::Result<_>>>())
}

pub(super) fn finish_prepared(
    mut prepared: PreparedCalls,
    monitor_index: &MonitorIndex,
    logs: Vec<SourceLog>,
) -> anyhow::Result<PreparedBlock> {
    prepared.results.extend(
        indexer::decode_events(
            prepared.plan.block_number,
            monitor_index,
            &prepared.plan.monitor_indices,
            logs,
        )?
        .into_iter()
        .map(DecodedResult::Event),
    );
    let monitors = prepared
        .plan
        .monitor_indices
        .iter()
        .map(|index| {
            monitor_index
                .monitor(*index)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("block plan references unknown monitor"))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(PreparedBlock {
        block_number: prepared.plan.block_number,
        monitor_indices: prepared.plan.monitor_indices,
        monitors,
        results: prepared.results,
    })
}

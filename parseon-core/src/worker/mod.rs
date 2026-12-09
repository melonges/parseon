mod commit;
mod prepare;
#[cfg(test)]
mod tests;

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::indexer;
use super::scheduler;
use super::status::ChainStatus;
use super::{BlockNumber, Chain, Cursor};
use crate::ports::{BlockCache, BlockSource, IndexStorage, Sink, Storage, Telemetry};

#[derive(Debug, Clone)]
pub(crate) struct WorkerConfig {
    pub(crate) chain: Chain,
    pub(crate) batch_size: NonZeroU64,
    pub(crate) block_concurrency: NonZeroUsize,
    pub(crate) poll_interval: Duration,
}

#[derive(Clone)]
pub(crate) struct WorkerDependencies {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) source: Arc<dyn BlockSource>,
    pub(crate) cache: Arc<dyn BlockCache>,
    pub(crate) storage_writes: Arc<Semaphore>,
    pub(crate) sink: Arc<dyn Sink>,
    pub(crate) telemetry: Arc<dyn Telemetry>,
}

#[derive(Clone, Copy)]
pub(crate) struct PollContext<'a> {
    pub(crate) storage: &'a dyn IndexStorage,
    pub(crate) source: &'a dyn BlockSource,
    pub(crate) cache: &'a dyn BlockCache,
    pub(crate) storage_writes: &'a Semaphore,
    pub(crate) sink: &'a dyn Sink,
    pub(crate) telemetry: &'a dyn Telemetry,
    pub(crate) cancel: &'a CancellationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PollResult {
    pub(crate) finalized_head: BlockNumber,
    pub(crate) decoded: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PollOutcome {
    Completed(PollResult),
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceStatus {
    pub(crate) chain_id: u64,
    pub(crate) finalized_head: BlockNumber,
}

pub(crate) async fn probe_source(source: &dyn BlockSource) -> anyhow::Result<SourceStatus> {
    let chain_id = source.chain_id().await?;
    let finalized_head = source.finalized_head().await.map_err(|error| {
        anyhow::anyhow!("RPC does not support the required finalized block tag: {error:#}")
    })?;
    Ok(SourceStatus { chain_id, finalized_head })
}

pub(crate) async fn run(
    config: WorkerConfig,
    dependencies: WorkerDependencies,
    status: ChainStatus,
    cancel: CancellationToken,
) {
    tracing::info!(chain_id = config.chain.id, "worker started");
    loop {
        if cancel.is_cancelled() {
            break;
        }
        match run_once(
            &config,
            PollContext {
                storage: dependencies.storage.as_ref(),
                source: dependencies.source.as_ref(),
                cache: dependencies.cache.as_ref(),
                storage_writes: dependencies.storage_writes.as_ref(),
                sink: dependencies.sink.as_ref(),
                telemetry: dependencies.telemetry.as_ref(),
                cancel: &cancel,
            },
        )
        .await
        {
            Ok(PollOutcome::Completed(poll)) => status.record_success(poll.finalized_head),
            Ok(PollOutcome::Cancelled) => break,
            Err(error) => {
                let message = status.record_error(&error);
                tracing::warn!(chain_id = config.chain.id, error = %message, "worker tick failed");
            }
        }
        tokio::select! {
            () = tokio::time::sleep(config.poll_interval) => {}
            () = cancel.cancelled() => break,
        }
    }
    tracing::info!(chain_id = config.chain.id, "worker stopped");
}

pub(crate) async fn run_once(
    config: &WorkerConfig,
    context: PollContext<'_>,
) -> anyhow::Result<PollOutcome> {
    let PollContext { storage, source, cache, telemetry, cancel, .. } = context;
    let finalized_head = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
        finalized_head = source.finalized_head() => finalized_head?,
    };
    let monitors = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
        monitors = storage.load_monitors(config.chain) => monitors?,
    };
    let monitor_index = indexer::MonitorIndex::new(monitors)?;
    let active = monitor_index.monitors();
    if active.is_empty() {
        if cancel.is_cancelled() {
            return Ok(PollOutcome::Cancelled);
        }
        telemetry.set_worker_lag(config.chain.id, 0);
        return Ok(PollOutcome::Completed(PollResult { finalized_head, decoded: 0 }));
    }

    let plans = scheduler::plan_blocks(active, finalized_head, config.batch_size);
    let mut decoded = 0;
    let mut progress = active.iter().map(|monitor| monitor.cursor.0).collect::<Vec<_>>();

    for window in prepare::plan_windows(plans, config.batch_size) {
        if let Some(query) = prepare::log_query(&window, &monitor_index)? {
            let prepared = tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
                prepared = prepare::prepare_event_window(
                    config,
                    context,
                    window,
                    query,
                    &monitor_index,
                ) => prepared?,
            };
            for prepared in prepared {
                match commit::commit_prepared(config.chain, context, prepared?, &mut progress)
                    .await?
                {
                    commit::CommitOutcome::Committed(count) => decoded += count,
                    commit::CommitOutcome::Cancelled => return Ok(PollOutcome::Cancelled),
                }
            }
        } else {
            let mut prepared = super::pipeline::ordered(
                window.into_iter().map(|plan| {
                    prepare::prepare_calls(config.chain, plan, &monitor_index, context)
                }),
                config.block_concurrency.get(),
            );
            loop {
                let next = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
                    next = prepared.next() => next,
                };
                let Some(prepared) = next else { break };
                let prepared = prepare::finish_prepared(prepared?, &monitor_index, Vec::new())?;
                match commit::commit_prepared(config.chain, context, prepared, &mut progress)
                    .await?
                {
                    commit::CommitOutcome::Committed(count) => decoded += count,
                    commit::CommitOutcome::Cancelled => return Ok(PollOutcome::Cancelled),
                }
            }
        }
    }

    if let Some(min_next) = active
        .iter()
        .zip(&progress)
        .map(|(monitor, cursor)| Cursor(*cursor).next(monitor.start_block))
        .min()
    {
        cache.evict_before(config.chain, min_next);
    }
    let lag = active
        .iter()
        .zip(&progress)
        .map(|(monitor, cursor)| {
            let target = monitor.end_block.unwrap_or(finalized_head).min(finalized_head);
            match *cursor {
                Some(cursor) => target.saturating_sub(cursor),
                None if monitor.start_block <= target => {
                    target.saturating_sub(monitor.start_block).saturating_add(1)
                }
                None => 0,
            }
        })
        .max()
        .unwrap_or(0);
    telemetry.set_worker_lag(config.chain.id, lag);
    Ok(PollOutcome::Completed(PollResult { finalized_head, decoded }))
}

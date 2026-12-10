pub(crate) mod budget;
mod commit;
mod prepare;
mod retry;
mod span;
#[cfg(test)]
mod tests;

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::indexer;
use super::scheduler;
use super::status::ChainStatus;
use super::{BlockNumber, Chain, Cursor};
use crate::ports::{BlockCache, BlockSource, IndexStorage, Sink, Storage, Telemetry};

#[derive(Debug, Clone)]
pub(crate) struct WorkerConfig {
    pub(crate) max_commit_rows: usize,
    pub(crate) prepared_bytes: usize,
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
    pub(crate) history_writes: Arc<Semaphore>,
    pub(crate) sink: Arc<dyn Sink>,
    pub(crate) telemetry: Arc<dyn Telemetry>,
}

#[derive(Clone, Copy)]
pub(crate) struct PollContext<'a> {
    pub(crate) status: Option<&'a ChainStatus>,
    pub(crate) storage: &'a dyn IndexStorage,
    pub(crate) source: &'a dyn BlockSource,
    pub(crate) cache: &'a dyn BlockCache,
    pub(crate) storage_writes: &'a Semaphore,
    pub(crate) history_writes: Option<&'a Semaphore>,
    pub(crate) sink: &'a dyn Sink,
    pub(crate) telemetry: &'a dyn Telemetry,
    pub(crate) cancel: &'a CancellationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PollResult {
    pub(crate) finalized_head: BlockNumber,
    pub(crate) decoded: usize,
    pub(crate) backlogged: bool,
    pub(crate) source_generation: u64,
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
    let owner = uuid::Uuid::new_v4().to_string();
    let mut live = config.clone();
    live.block_concurrency = NonZeroUsize::MIN;
    let mut history = config.clone();
    let remaining = config.block_concurrency.get() - 1;
    let status_book = parking_lot::Mutex::new([None, None]);
    let lane_cancel = cancel.child_token();
    let schedule = |config, lane| {
        let future =
            run_lane(config, &dependencies, &status, &lane_cancel, &owner, lane, &status_book);
        let token = &lane_cancel;
        async move {
            let conflict = future.await;
            token.cancel();
            conflict
        }
    };
    let stopped = if let Some(concurrency) = NonZeroUsize::new(remaining) {
        history.block_concurrency = concurrency;
        history.prepared_bytes -= history.prepared_bytes / 2;
        live.prepared_bytes = (live.prepared_bytes / 2).max(1);
        let (live, history) =
            tokio::join!(schedule(&live, Lane::Live), schedule(&history, Lane::History));
        live.or(history)
    } else {
        schedule(&config, Lane::All).await
    };
    if let Some((conflict, epoch)) = stopped {
        loop {
            match dependencies
                .storage
                .suspend_chain(
                    conflict,
                    crate::ports::SuspensionFence::Writer { owner: &owner, epoch },
                )
                .await
            {
                Ok(true) => {
                    status.record_suspension(&conflict);
                    cancel.cancelled().await;
                    break;
                }
                Ok(false) => break,
                Err(error) => {
                    status.record_error(&error);
                    tokio::select! {
                        () = cancel.cancelled() => break,
                        () = tokio::time::sleep(config.poll_interval) => {}
                    }
                }
            }
        }
    }
    if let Err(error) = dependencies.storage.release_writer(config.chain, &owner).await {
        tracing::warn!(chain_id = config.chain.id, %error, "releasing writer lease failed");
    }
    tracing::info!(chain_id = config.chain.id, "worker stopped");
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lane {
    All,
    Live,
    History,
}

impl Lane {
    fn accepts(self, monitor: &crate::monitor::Monitor, head: BlockNumber) -> bool {
        let near_head = monitor.next_block() >= head.saturating_sub(8);
        self == Self::All || (self == Self::Live) == near_head
    }
}

#[derive(Default)]
struct LaneState {
    verified: Option<(u64, i64)>,
    index: indexer::MonitorIndex,
    retries: retry::RangeRetries,
    error: Option<Arc<str>>,
}

async fn run_lane(
    config: &WorkerConfig,
    dependencies: &WorkerDependencies,
    status: &ChainStatus,
    cancel: &CancellationToken,
    owner: &str,
    lane: Lane,
    status_book: &parking_lot::Mutex<[Option<String>; 2]>,
) -> Option<(crate::CheckpointMismatch, i64)> {
    let slot = usize::from(lane == Lane::History);
    let mut cached_head = None;
    let mut state = LaneState::default();
    let context = PollContext {
        status: Some(status),
        storage: dependencies.storage.as_ref(),
        source: dependencies.source.as_ref(),
        cache: dependencies.cache.as_ref(),
        storage_writes: dependencies.storage_writes.as_ref(),
        history_writes: (lane != Lane::Live).then_some(dependencies.history_writes.as_ref()),
        sink: dependencies.sink.as_ref(),
        telemetry: dependencies.telemetry.as_ref(),
        cancel,
    };
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let cached =
            cached_head.filter(|(_, when): &((u64, BlockNumber), tokio::time::Instant)| {
                when.elapsed() < config.poll_interval
            });
        let now = tokio::time::Instant::now();
        match poll(config, context, owner, cached.map(|(head, _)| head), lane, &mut state).await {
            Ok(PollOutcome::Completed(result)) => {
                {
                    let mut errors = status_book.lock();
                    errors[slot] = state.error.as_deref().map(str::to_owned);
                    status.record_success(result.finalized_head);
                    if let Some(error) = errors.iter().flatten().next() {
                        status.record_error(&anyhow::anyhow!("{error}"));
                    }
                }
                if result.backlogged {
                    let head = (result.source_generation, result.finalized_head);
                    cached_head = Some(
                        cached.filter(|(previous, _)| *previous == head).unwrap_or((head, now)),
                    );
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            Ok(PollOutcome::Cancelled) => break,
            Err(error) => {
                if let Some(conflict) = error.downcast_ref::<FencedConflict>() {
                    return Some((conflict.conflict, conflict.epoch));
                }
                let message = status.record_error(&error);
                status_book.lock()[slot] = Some(message.clone());
                tracing::warn!(chain_id = config.chain.id, error = %message, "worker tick failed");
            }
        }
        cached_head = None;
        tokio::select! {
            () = tokio::time::sleep(config.poll_interval) => {}
            () = cancel.cancelled() => break,
        }
    }
    None
}

#[cfg(test)]
pub(crate) async fn run_once(
    config: &WorkerConfig,
    context: PollContext<'_>,
) -> anyhow::Result<PollOutcome> {
    poll(config, context, "test-writer", None, Lane::All, &mut LaneState::default()).await
}

#[derive(Debug, thiserror::Error)]
#[error("worker cancelled")]
struct Cancelled;

#[derive(Debug, thiserror::Error)]
#[error("{conflict}")]
struct FencedConflict {
    conflict: crate::CheckpointMismatch,
    epoch: i64,
}

fn fence_error(error: anyhow::Error, epoch: i64) -> anyhow::Error {
    if let Some(conflict) = error.downcast_ref::<crate::CheckpointMismatch>().copied() {
        error.context(FencedConflict { conflict, epoch })
    } else {
        error
    }
}

impl PollContext<'_> {
    async fn writer(
        self,
        chain: crate::Chain,
        owner: &str,
        source_generation: u64,
        finalized_head: BlockNumber,
        verified: &mut Option<(u64, i64)>,
    ) -> anyhow::Result<Option<i64>> {
        let Some(writer_epoch) =
            self.storage.acquire_writer(chain, owner, self.source.rpc_endpoint().as_ref()).await?
        else {
            return Ok(None);
        };
        if *verified != Some((source_generation, writer_epoch)) {
            if let Some(boundary) = self.storage.published_boundary(chain).await? {
                self.read(boundary.verify(self.source, finalized_head))
                    .await?
                    .map_err(|error| fence_error(error, writer_epoch))?;
            }
            *verified = Some((source_generation, writer_epoch));
        }
        Ok(Some(writer_epoch))
    }

    async fn read<T>(self, read: impl std::future::Future<Output = T>) -> anyhow::Result<T> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(Cancelled.into()),
            result = read => Ok(result),
        }
    }
}

fn lag(
    monitor: &crate::monitor::Monitor,
    cursor: Option<BlockNumber>,
    head: BlockNumber,
) -> BlockNumber {
    let target = monitor.end_block.unwrap_or(head).min(head);
    match cursor {
        Some(height) => target.saturating_sub(height),
        None => target.checked_sub(monitor.start_block).map_or(0, |diff| diff.saturating_add(1)),
    }
}

async fn poll(
    config: &WorkerConfig,
    context: PollContext<'_>,
    owner: &str,
    cached_head: Option<(u64, BlockNumber)>,
    lane: Lane,
    state: &mut LaneState,
) -> anyhow::Result<PollOutcome> {
    let PollContext { source, cancel, .. } = context;
    let generation = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
        guard = source.pin_generation() => guard,
    };
    let source_generation = generation.as_deref().copied().unwrap_or(0);
    let finalized_head =
        if let Some((_, head)) = cached_head.filter(|(epoch, _)| *epoch == source_generation) {
            head
        } else {
            state.verified = None;
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
                head = source.finalized_head() => head?,
            }
        };
    let Some(writer_epoch) = context
        .writer(config.chain, owner, source_generation, finalized_head, &mut state.verified)
        .await?
    else {
        return Ok(PollOutcome::Completed(PollResult {
            finalized_head,
            decoded: 0,
            backlogged: false,
            source_generation,
        }));
    };
    index_intervals(config, context, lane, writer_epoch, finalized_head, source_generation, state)
        .await
        .map_err(|error| fence_error(error, writer_epoch))
}

async fn index_intervals(
    config: &WorkerConfig,
    context: PollContext<'_>,
    lane: Lane,
    writer_epoch: i64,
    finalized_head: BlockNumber,
    source_generation: u64,
    state: &mut LaneState,
) -> anyhow::Result<PollOutcome> {
    let PollContext { storage, cache, telemetry, cancel, .. } = context;
    let monitors = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(PollOutcome::Cancelled),
        monitors = storage.load_monitors(config.chain) => monitors?,
    };
    let (scheduled, others): (Vec<_>, Vec<_>) =
        monitors.into_iter().partition(|monitor| lane.accepts(monitor, finalized_head));
    let monitor_index = &mut state.index;
    let reused = monitor_index.refresh(scheduled)?;
    telemetry.record_monitor_index(config.chain.id, reused);
    let active = monitor_index.monitors();
    let mut decoded = 0;
    let mut progress = active
        .iter()
        .map(|m| span::Progress { cursor: m.cursor.0, hash: m.cursor_hash })
        .collect::<Vec<_>>();
    state.retries.refresh(active);
    let planning_head =
        if lane == Lane::History { finalized_head.saturating_sub(9) } else { finalized_head };
    for mut plan in scheduler::plan_spans(active, planning_head, config.batch_size) {
        state.retries.prepare(&mut plan, active, &progress);
        let members = plan.monitor_indices.clone();
        let to = plan.to;
        let near_head = plan.from >= finalized_head.saturating_sub(8);
        let mut span = span::Span {
            config,
            context: if lane == Lane::All && near_head {
                PollContext { history_writes: None, ..context }
            } else {
                context
            },
            index: monitor_index,
            progress: &mut progress,
            writer_epoch,
            plan,
            pinned: None,
            strict_failure: None,
        };
        match span.run().await {
            Err(error) if error.is::<Cancelled>() => return Ok(PollOutcome::Cancelled),
            Ok(commit::CommitOutcome::Committed(count)) => decoded += count,
            Ok(commit::CommitOutcome::Cancelled) => return Ok(PollOutcome::Cancelled),
            Err(error) if error.is::<crate::CheckpointMismatch>() => return Err(error),
            Err(error) => {
                let message = Arc::<str>::from(crate::status::safe_error_message(&error));
                for i in members {
                    let monitor = &active[i];
                    let next = Cursor(progress[i].cursor).next(monitor.start_block);
                    if let Some(range) = crate::ports::BlockRange::new(next, to)
                        && retry::affects_monitor(&error, monitor)
                    {
                        state.retries.fail(
                            monitor,
                            range,
                            config.poll_interval,
                            Arc::clone(&message),
                            error
                                .downcast_ref::<crate::ports::sink::RetentionExceeded>()
                                .map(|e| e.block_number),
                        );
                    }
                }
            }
        }
    }

    let overall_lag =
        update_working_set(cache, config.chain, active, &others, &progress, finalized_head);
    let pending = state.retries.pending(active, &progress);
    let blocked = pending.as_ref().map(|(range, _)| *range);
    state.error = pending.map(|(_, message)| message);
    telemetry.set_worker_lag(config.chain.id, overall_lag);
    if let Some(status) = context.status {
        status.record_progress(
            finalized_head,
            overall_lag,
            usize::from(lane == Lane::History),
            blocked,
        );
    }
    let backlogged = active.iter().zip(&progress).any(|(monitor, position)| {
        let next = Cursor(position.cursor).next(monitor.start_block);
        next <= planning_head.min(monitor.end_block.unwrap_or(planning_head))
            && state
                .retries
                .allowed_end(monitor, next, planning_head, tokio::time::Instant::now())
                .is_some()
    });
    if !backlogged && let Some(message) = &state.error {
        anyhow::bail!("{message}");
    }
    Ok(PollOutcome::Completed(PollResult {
        finalized_head,
        decoded,
        backlogged,
        source_generation,
    }))
}

fn update_working_set(
    cache: &dyn BlockCache,
    chain: Chain,
    active: &[Arc<crate::monitor::Monitor>],
    others: &[crate::monitor::Monitor],
    progress: &[span::Progress],
    finalized_head: BlockNumber,
) -> BlockNumber {
    let positions =
        active.iter().zip(progress).map(|(monitor, pos)| (monitor.as_ref(), pos.cursor)).chain(
            others
                .iter()
                .filter(|monitor| monitor.enabled && !monitor.completed)
                .map(|monitor| (monitor, monitor.cursor.0)),
        );
    if let Some(min_next) =
        positions.clone().map(|(monitor, cursor)| Cursor(cursor).next(monitor.start_block)).min()
    {
        cache.evict_before(chain, min_next);
    }
    positions.map(|(monitor, cursor)| lag(monitor, cursor, finalized_head)).max().unwrap_or(0)
}

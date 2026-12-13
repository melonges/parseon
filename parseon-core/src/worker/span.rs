use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures_util::{FutureExt, StreamExt};

use super::budget::{Budget, PreparedLimit};
use super::commit::{self, CommitOutcome};
use super::prepare;
use super::{PollContext, WorkerConfig};
use crate::exception::{DecodeException, DecodedCandidates, FilterRejection};
use crate::indexer::{self, MonitorIndex};
use crate::monitor::{DecodePolicy, Monitor};
use crate::ports::{BlockCommit, BlockRange, LogQuery, LogTarget};
use crate::scheduler::{BlockPlan, SpanPlan};
use crate::{B256, BlockNumber, BlockRef, DecodedResult, SourceLog, Target};

#[derive(Clone, Copy)]
pub(super) struct Progress {
    pub(super) cursor: Option<BlockNumber>,
    pub(super) hash: Option<B256>,
}

pub(super) struct Span<'a> {
    pub(super) config: &'a WorkerConfig,
    pub(super) context: PollContext<'a>,
    pub(super) index: &'a MonitorIndex,
    pub(super) progress: &'a mut [Progress],
    pub(super) writer_epoch: i64,
    pub(super) plan: SpanPlan,
    pub(super) pinned: Option<BlockRef>,
    pub(super) strict_failure: Option<String>,
    pub(super) receipt_failures: Vec<(Vec<usize>, anyhow::Error)>,
}

#[derive(Debug, thiserror::Error)]
#[error("monitor {monitor_id} exceeds MAX_COMMIT_ROWS in block {block}")]
pub(super) struct MonitorRowsExceeded {
    pub(super) monitor_id: crate::MonitorId,
    block: BlockNumber,
}

#[derive(Default)]
struct CommitRows {
    indices: Vec<usize>,
    results: Vec<DecodedResult>,
    exceptions: Vec<DecodeException>,
    rejections: Vec<FilterRejection>,
}

impl CommitRows {
    fn len(&self) -> usize {
        self.results
            .len()
            .saturating_add(self.exceptions.len())
            .saturating_add(self.rejections.len())
    }
}

impl Span<'_> {
    pub(super) async fn run(&mut self) -> anyhow::Result<CommitOutcome> {
        let monitors = self.index.monitors();
        self.plan.monitor_indices.retain(|&i| {
            let previous = self.progress[i].cursor;
            previous.map_or(Some(monitors[i].start_block), |n| n.checked_add(1))
                == Some(self.plan.from)
        });
        if self.plan.monitor_indices.is_empty() {
            return Ok(CommitOutcome::Committed(0));
        }

        let mut anchors = BTreeSet::new();
        let mut targets = BTreeSet::new();
        for &i in &self.plan.monitor_indices {
            let previous = self.progress[i];
            if let Some((number, hash)) = previous.cursor.zip(previous.hash) {
                anchors.insert((number, hash));
            }
            match monitors[i].target.as_ref() {
                Target::AddressActivity(_) | Target::Call(_) => {}
                Target::Event(target) => {
                    if let Some(scope) = monitors[i].filter.indexed_topics() {
                        let mut query_target = LogTarget::new(target.address, target.topic0);
                        query_target.indexed = scope;
                        targets.insert(query_target);
                    }
                }
            }
        }
        for (number, hash) in anchors {
            let observed = self.block_ref(number).await?;
            if observed.hash != hash {
                return Err(crate::CheckpointMismatch {
                    chain: self.config.chain,
                    number,
                    expected: hash,
                    observed: observed.hash,
                }
                .into());
            }
        }
        let range = BlockRange::new(self.plan.from, self.plan.to)
            .ok_or_else(|| anyhow::anyhow!("invalid span"))?;
        let targets = targets.into_iter().collect::<Vec<_>>();
        let mut pending = vec![range];
        let mut total = 0;
        while let Some(range) = pending.pop() {
            self.plan.from = range.start();
            self.plan.to = range.end();
            let query = self.log_query(range, targets.clone()).await?;
            let logs = match self
                .context
                .read(prepare::fetch_logs(
                    self.context,
                    query,
                    Budget::new(self.config.prepared_bytes / 2),
                ))
                .await?
            {
                Err(error) if error.is::<PreparedLimit>() && range.start() < range.end() => {
                    let middle = range.start().midpoint(range.end());
                    pending.push(
                        BlockRange::new(middle + 1, range.end()).expect("right half is ordered"),
                    );
                    pending.push(
                        BlockRange::new(range.start(), middle).expect("left half is ordered"),
                    );
                    continue;
                }
                result => result?,
            };
            let outcome = if self.uses_transactions() {
                self.publish_calls(range, logs).await?
            } else {
                self.publish_events(logs).await?
            };
            match outcome {
                CommitOutcome::Cancelled => return Ok(CommitOutcome::Cancelled),
                CommitOutcome::Committed(count) => total += count,
            }
            if self.plan.monitor_indices.is_empty() {
                break;
            }
        }
        if let Some(message) = self.strict_failure.take() {
            anyhow::bail!(message);
        }
        Ok(CommitOutcome::Committed(total))
    }

    fn uses_transactions(&self) -> bool {
        self.plan
            .monitor_indices
            .iter()
            .any(|&i| !matches!(self.index.monitors()[i].target.as_ref(), Target::Event(_)))
    }

    async fn block_ref(&self, height: BlockNumber) -> anyhow::Result<BlockRef> {
        self.context.read(self.context.source.block_ref(self.config.chain, height)).await?
    }

    async fn log_query(
        &mut self,
        range: BlockRange,
        targets: Vec<LogTarget>,
    ) -> anyhow::Result<LogQuery> {
        self.pinned = if range.start() == range.end() && !targets.is_empty() {
            Some(self.block_ref(range.start()).await?)
        } else {
            None
        };
        Ok(match self.pinned {
            Some(block) => LogQuery::at_block(block, targets),
            None => LogQuery::new(range, targets),
        })
    }

    async fn transaction_blocks(
        &self,
        range: BlockRange,
        logs: &BTreeMap<BlockNumber, Vec<SourceLog>>,
    ) -> anyhow::Result<Option<BTreeSet<BlockNumber>>> {
        let targets = self
            .plan
            .monitor_indices
            .iter()
            .map(|&i| self.index.monitors()[i].target.as_ref())
            .filter(|target| !matches!(target, Target::Event(_)))
            .collect::<Vec<_>>();
        let Some(mut heights) = self
            .context
            .read(self.context.source.historical_transaction_blocks(
                self.config.chain,
                range,
                &targets,
            ))
            .await??
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            heights.iter().all(|height| (range.start()..=range.end()).contains(height)),
            "transaction candidate outside requested span"
        );
        heights.extend(logs.keys().copied());
        heights.insert(range.end());
        Ok(Some(heights))
    }

    async fn publish_calls(
        &mut self,
        range: BlockRange,
        mut logs: BTreeMap<BlockNumber, Vec<SourceLog>>,
    ) -> anyhow::Result<CommitOutcome> {
        let heights = self.transaction_blocks(range, &logs).await?;
        let config = self.config;
        let index = self.index;
        let context = self.context;
        let mut decoded = 0;
        while self.uses_transactions() {
            let members: Arc<[usize]> = self.plan.monitor_indices.clone().into();
            let remaining = self.plan.from..=self.plan.to;
            let blocks: Box<dyn Iterator<Item = u64> + Send + '_> = match &heights {
                Some(set) => Box::new(set.range(remaining).copied()),
                None => Box::new(remaining),
            };
            let mut calls = crate::pipeline::ordered(
                blocks.map(|height| {
                    prepare::prepare_calls(
                        config.chain,
                        BlockPlan { block_number: height, monitor_indices: members.clone() },
                        index,
                        context,
                        Budget::new(config.prepared_bytes / 4 / config.block_concurrency.get()),
                    )
                    .map(move |result| (height, result))
                }),
                config.block_concurrency.get(),
            );
            loop {
                let Some((height, call)) = context.read(calls.next()).await? else {
                    return Ok(CommitOutcome::Committed(decoded));
                };
                if let Err(error) = &call
                    && let Some(conflict) = error.downcast_ref::<crate::CheckpointMismatch>()
                {
                    return Err((*conflict).into());
                }
                if self.plan.from < height {
                    let boundary = self.block_ref(height - 1).await?;
                    if let CommitOutcome::Cancelled = self
                        .publish(self.plan.from, boundary, Vec::new(), Vec::new(), Vec::new())
                        .await?
                    {
                        return Ok(CommitOutcome::Cancelled);
                    }
                    self.plan.from = height;
                }
                let call = match call {
                    Ok(call) => call,
                    Err(error) => {
                        let Some(hold) = error.downcast_ref::<prepare::ReceiptHold>() else {
                            return Err(error);
                        };
                        for &i in &self.plan.monitor_indices {
                            verify_parent(hold.boundary, self.progress[i].hash)?;
                        }
                        self.plan.from = hold.boundary.number;
                        self.plan
                            .monitor_indices
                            .retain(|i| hold.monitors.binary_search(i).is_err());
                        self.receipt_failures.push((hold.monitors.clone(), error));
                        break;
                    }
                };
                let mut rows = call.results;
                let mut exceptions = call.exceptions;
                let mut rejections = call.rejections;
                if let Some(events) = logs.remove(&height) {
                    verify_event_hashes(call.boundary, &events)?;
                    let (events, errors, rejected) = self.decode_events(
                        height,
                        events,
                        &mut Budget::new(config.prepared_bytes / 4),
                    )?;
                    rows.extend(events);
                    exceptions.extend(errors);
                    rejections.extend(rejected);
                }
                match self.publish(height, call.boundary, rows, exceptions, rejections).await? {
                    CommitOutcome::Cancelled => return Ok(CommitOutcome::Cancelled),
                    CommitOutcome::Committed(count) => decoded += count,
                }
                self.plan.from = height.saturating_add(1);
                if self.plan.monitor_indices.is_empty() {
                    return Ok(CommitOutcome::Committed(decoded));
                }
            }
        }
        if self.plan.monitor_indices.is_empty() {
            return Ok(CommitOutcome::Committed(decoded));
        }
        match self.publish_events(logs).await? {
            CommitOutcome::Cancelled => Ok(CommitOutcome::Cancelled),
            CommitOutcome::Committed(count) => Ok(CommitOutcome::Committed(decoded + count)),
        }
    }

    fn decode_events(
        &self,
        height: BlockNumber,
        events: Vec<SourceLog>,
        budget: &mut Budget,
    ) -> anyhow::Result<DecodedCandidates<DecodedResult>> {
        let (rows, exceptions, rejections) =
            indexer::decode_events(budget, height, self.index, &self.plan.monitor_indices, events)?;
        Ok((rows.into_iter().map(DecodedResult::Event).collect(), exceptions, rejections))
    }

    async fn publish_events(
        &mut self,
        logs: BTreeMap<BlockNumber, Vec<SourceLog>>,
    ) -> anyhow::Result<CommitOutcome> {
        let mut from = self.plan.from;
        let mut rows = Vec::new();
        let mut rejections = Vec::new();
        let mut held_bytes = 0_usize;
        let mut started = std::time::Instant::now();
        let block_limit = self.config.prepared_bytes / 4;
        let mut decoded = 0;
        let mut end_boundary = None;
        for (height, events) in logs {
            let event_boundary = if height == self.plan.to || !self.receipt_failures.is_empty() {
                let boundary = self.block_ref(height).await?;
                verify_event_hashes(boundary, &events)?;
                Some(boundary)
            } else {
                None
            };
            if height == self.plan.to {
                end_boundary = event_boundary;
            }
            let mut budget = Budget::new(block_limit);
            let (block_rows, exceptions, rejected) =
                self.decode_events(height, events, &mut budget)?;
            let bytes = block_limit - budget.remaining;
            if from < height
                && (!exceptions.is_empty()
                    || held_bytes.saturating_add(bytes) > block_limit
                    || started.elapsed() >= std::time::Duration::from_millis(250)
                    || rows
                        .len()
                        .saturating_add(block_rows.len())
                        .saturating_add(rejections.len())
                        .saturating_add(rejected.len())
                        > self.config.max_commit_rows)
            {
                let boundary = self.block_ref(height - 1).await?;
                match self
                    .publish(
                        from,
                        boundary,
                        std::mem::take(&mut rows),
                        Vec::new(),
                        std::mem::take(&mut rejections),
                    )
                    .await?
                {
                    CommitOutcome::Cancelled => return Ok(CommitOutcome::Cancelled),
                    CommitOutcome::Committed(count) => decoded += count,
                }
                from = height;
                held_bytes = 0;
                started = std::time::Instant::now();
            }
            held_bytes = held_bytes.saturating_add(bytes);
            rows.extend(block_rows);
            rejections.extend(rejected);
            if !exceptions.is_empty() {
                let boundary = match event_boundary {
                    Some(boundary) => boundary,
                    None => self.block_ref(height).await?,
                };
                match self
                    .publish(
                        from,
                        boundary,
                        std::mem::take(&mut rows),
                        exceptions,
                        std::mem::take(&mut rejections),
                    )
                    .await?
                {
                    CommitOutcome::Cancelled => return Ok(CommitOutcome::Cancelled),
                    CommitOutcome::Committed(count) => decoded += count,
                }
                if height == self.plan.to || self.plan.monitor_indices.is_empty() {
                    return Ok(CommitOutcome::Committed(decoded));
                }
                from = height + 1;
                held_bytes = 0;
                started = std::time::Instant::now();
            }
        }
        let boundary = match end_boundary {
            Some(boundary) => boundary,
            None => self.block_ref(self.plan.to).await?,
        };
        match self.publish(from, boundary, rows, Vec::new(), rejections).await? {
            CommitOutcome::Cancelled => Ok(CommitOutcome::Cancelled),
            CommitOutcome::Committed(count) => Ok(CommitOutcome::Committed(decoded + count)),
        }
    }

    async fn publish(
        &mut self,
        from_block: BlockNumber,
        boundary: BlockRef,
        mut results: Vec<DecodedResult>,
        mut exceptions: Vec<DecodeException>,
        mut rejections: Vec<FilterRejection>,
    ) -> anyhow::Result<CommitOutcome> {
        if let Some(pinned) = self.pinned {
            pinned.verify_observation(boundary)?;
        }
        let failed_ids: BTreeMap<_, _> =
            exceptions.iter().map(|exception| (exception.monitor_id, exception)).collect();
        self.plan.monitor_indices.retain(|&i| {
            let monitor = &self.index.monitors()[i];
            if monitor.decode_policy == DecodePolicy::Strict
                && let Some(failure) = failed_ids.get(&monitor.id.get())
            {
                self.strict_failure.get_or_insert_with(|| {
                    format!(
                        "monitor {} held before block {}: {}",
                        monitor.id, failure.block_number, failure.reason
                    )
                });
                return false;
            }
            true
        });
        if self.plan.monitor_indices.is_empty() {
            return Ok(CommitOutcome::Committed(0));
        }
        if self.strict_failure.is_some() {
            let eligible: BTreeSet<_> = self
                .plan
                .monitor_indices
                .iter()
                .map(|&i| self.index.monitors()[i].id.get())
                .collect();
            results.retain(|row| match row {
                DecodedResult::AddressActivity(a) => eligible.contains(&a.monitor_id.get()),
                DecodedResult::Call(c) => eligible.contains(&c.monitor_id.get()),
                DecodedResult::Event(e) => eligible.contains(&e.monitor_id.get()),
            });
            exceptions.retain(|exception| eligible.contains(&exception.monitor_id));
            rejections.retain(|candidate| eligible.contains(&candidate.monitor_id));
        }
        let indices = self.plan.monitor_indices.clone();
        let limit = self.config.max_commit_rows;
        let batch = CommitRows { indices, results, exceptions, rejections };
        if batch.len() <= limit && batch.indices.len() <= limit {
            return self.write_batch(from_block, boundary, batch).await;
        }
        let mut per_monitor = BTreeMap::<u64, CommitRows>::new();
        for row in batch.results {
            let id = match &row {
                DecodedResult::AddressActivity(a) => a.monitor_id,
                DecodedResult::Call(c) => c.monitor_id,
                DecodedResult::Event(e) => e.monitor_id,
            };
            per_monitor.entry(id.get()).or_default().results.push(row);
        }
        for item in batch.rejections {
            per_monitor.entry(item.monitor_id).or_default().rejections.push(item);
        }
        for item in batch.exceptions {
            per_monitor.entry(item.monitor_id).or_default().exceptions.push(item);
        }
        let mut total = 0;
        let mut pending = CommitRows::default();
        for i in batch.indices {
            let id = self.index.monitors()[i].id;
            let mut rows = per_monitor.remove(&id.get()).unwrap_or_default();
            if rows.len() > limit {
                return Err(MonitorRowsExceeded { monitor_id: id, block: boundary.number }.into());
            }
            if pending.len().saturating_add(rows.len()) > limit || pending.indices.len() == limit {
                match self.write_batch(from_block, boundary, std::mem::take(&mut pending)).await? {
                    CommitOutcome::Cancelled => return Ok(CommitOutcome::Cancelled),
                    CommitOutcome::Committed(count) => total += count,
                }
            }
            pending.indices.push(i);
            pending.results.append(&mut rows.results);
            pending.exceptions.append(&mut rows.exceptions);
            pending.rejections.append(&mut rows.rejections);
        }
        match self.write_batch(from_block, boundary, pending).await? {
            CommitOutcome::Cancelled => Ok(CommitOutcome::Cancelled),
            CommitOutcome::Committed(count) => Ok(CommitOutcome::Committed(total + count)),
        }
    }

    async fn write_batch(
        &mut self,
        from_block: BlockNumber,
        boundary: BlockRef,
        batch: CommitRows,
    ) -> anyhow::Result<CommitOutcome> {
        let CommitRows { indices, results, exceptions, rejections } = batch;
        let mut monitors = Vec::<Arc<Monitor>>::with_capacity(indices.len());
        for &i in &indices {
            monitors.push(Arc::clone(&self.index.monitors()[i]));
            if from_block == boundary.number {
                verify_parent(boundary, self.progress[i].hash)?;
            }
        }
        let outcome = commit::publish(
            self.context,
            BlockCommit {
                chain: self.config.chain,
                writer_epoch: self.writer_epoch,
                from_block,
                boundary,
                monitors,
                results,
                exceptions,
                rejections,
            },
        )
        .await?;
        if matches!(outcome, CommitOutcome::Committed(_)) {
            for i in indices {
                self.progress[i] =
                    Progress { cursor: Some(boundary.number), hash: Some(boundary.hash) };
            }
        }
        Ok(outcome)
    }
}

fn verify_parent(boundary: BlockRef, expected: Option<B256>) -> anyhow::Result<()> {
    if let Some(expected) = expected
        && boundary.parent_hash != expected
    {
        return Err(crate::CheckpointMismatch {
            chain: boundary.chain,
            number: boundary.number.saturating_sub(1),
            expected,
            observed: boundary.parent_hash,
        }
        .into());
    }
    Ok(())
}

fn verify_event_hashes(boundary: BlockRef, events: &[SourceLog]) -> anyhow::Result<()> {
    if let Some(log) = events.iter().find(|log| log.block_hash != boundary.hash) {
        return Err(crate::CheckpointMismatch {
            chain: boundary.chain,
            number: boundary.number,
            expected: boundary.hash,
            observed: log.block_hash,
        }
        .into());
    }
    Ok(())
}

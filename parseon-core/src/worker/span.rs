use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures_util::StreamExt;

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
        let mut has_calls = false;
        for &i in &self.plan.monitor_indices {
            let previous = self.progress[i];
            if let Some((number, hash)) = previous.cursor.zip(previous.hash) {
                anchors.insert((number, hash));
            }
            match monitors[i].target.as_ref() {
                Target::AddressActivity(_) | Target::Call(_) => has_calls = true,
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
            let observed = self
                .context
                .read(self.context.source.block_ref(self.config.chain, number))
                .await??;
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
            let outcome = if has_calls {
                self.publish_calls(logs).await?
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

    async fn log_query(
        &mut self,
        range: BlockRange,
        targets: Vec<LogTarget>,
    ) -> anyhow::Result<LogQuery> {
        self.pinned = if range.start() == range.end() && !targets.is_empty() {
            Some(
                self.context
                    .read(self.context.source.block_ref(self.config.chain, range.start()))
                    .await??,
            )
        } else {
            None
        };
        Ok(match self.pinned {
            Some(block) => LogQuery::at_block(block, targets),
            None => LogQuery::new(range, targets),
        })
    }

    async fn publish_calls(
        &mut self,
        mut logs: BTreeMap<BlockNumber, Vec<SourceLog>>,
    ) -> anyhow::Result<CommitOutcome> {
        let members: Arc<[usize]> = self.plan.monitor_indices.clone().into();
        let config = self.config;
        let index = self.index;
        let context = self.context;
        let mut calls = crate::pipeline::ordered(
            (self.plan.from..=self.plan.to).map(|height| {
                prepare::prepare_calls(
                    config.chain,
                    BlockPlan { block_number: height, monitor_indices: members.clone() },
                    index,
                    context,
                    Budget::new(config.prepared_bytes / 4 / config.block_concurrency.get()),
                )
            }),
            config.block_concurrency.get(),
        );
        let mut decoded = 0;
        while let Some(call) = context.read(calls.next()).await? {
            let call = call?;
            let height = call.boundary.number;
            let mut rows = call.results;
            let mut exceptions = call.exceptions;
            let mut rejections = call.rejections;
            if let Some(events) = logs.remove(&height) {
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
        }
        Ok(CommitOutcome::Committed(decoded))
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
        for (height, events) in logs {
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
                let boundary = self
                    .context
                    .read(self.context.source.block_ref(self.config.chain, height - 1))
                    .await??;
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
                let boundary = self
                    .context
                    .read(self.context.source.block_ref(self.config.chain, height))
                    .await??;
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
        let boundary = self
            .context
            .read(self.context.source.block_ref(self.config.chain, self.plan.to))
            .await??;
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
            if from_block == boundary.number
                && let Some(hash) = self.progress[i].hash
                && boundary.parent_hash != hash
            {
                return Err(crate::CheckpointMismatch {
                    chain: self.config.chain,
                    number: from_block.saturating_sub(1),
                    expected: hash,
                    observed: boundary.parent_hash,
                }
                .into());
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

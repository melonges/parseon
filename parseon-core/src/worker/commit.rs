use super::PollContext;
use crate::DecodedResult;
use crate::ports::{BlockCommit, InFlightGuard};

pub(super) enum CommitOutcome {
    Committed(usize),
    Cancelled,
}

pub(super) async fn publish(
    context: PollContext<'_>,
    commit: BlockCommit,
) -> anyhow::Result<CommitOutcome> {
    let chain = commit.chain;
    let mut counts = crate::ports::telemetry::ResultCounts::default();
    for row in &commit.results {
        match row {
            DecodedResult::Call(_) => counts.calls += 1,
            DecodedResult::Event(_) => counts.events += 1,
            DecodedResult::AddressActivity(_) => counts.address_activity += 1,
        }
    }
    let heights = commit.boundary.number.saturating_sub(commit.from_block).saturating_add(1);
    let _history_permit = if let Some(history) = context.history_writes {
        tokio::select! {
            biased;
            () = context.cancel.cancelled() => return Ok(CommitOutcome::Cancelled),
            permit = history.acquire() => Some(permit?),
        }
    } else {
        None
    };
    let permit = tokio::select! {
        biased;
        () = context.cancel.cancelled() => return Ok(CommitOutcome::Cancelled),
        permit = context.storage_writes.acquire() => permit?,
    };
    let in_flight = InFlightGuard::new(context.telemetry, chain.id, "storage");
    let started = std::time::Instant::now();
    let result = context.storage.commit_block(&commit).await;
    drop(in_flight);
    drop(permit);
    match result {
        Ok(()) => {
            if let Some(status) = context.status {
                status.record_commit();
            }
            context.telemetry.record_commit(
                chain.id,
                heights,
                counts,
                "success",
                started.elapsed(),
            );
            if !commit.results.is_empty() {
                context.sink.notify();
            }
            Ok(CommitOutcome::Committed(commit.results.len()))
        }
        Err(error) => {
            context.telemetry.record_commit(chain.id, heights, counts, "error", started.elapsed());
            Err(error)
        }
    }
}

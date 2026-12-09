use super::prepare::PreparedBlock;
use super::{BlockNumber, Chain, PollContext};
use crate::DecodedResult;
use crate::ports::{BlockCommit, InFlightGuard, SinkBatch};

pub(super) enum CommitOutcome {
    Committed(usize),
    Cancelled,
}

pub(super) async fn commit_prepared(
    chain: Chain,
    context: PollContext<'_>,
    prepared: PreparedBlock,
    progress: &mut [Option<BlockNumber>],
) -> anyhow::Result<CommitOutcome> {
    let calls =
        prepared.results.iter().filter(|result| matches!(result, DecodedResult::Call(_))).count()
            as u64;
    let events = prepared.results.len() as u64 - calls;
    let commit = BlockCommit {
        chain,
        block_number: prepared.block_number,
        monitors: prepared.monitors,
        results: prepared.results,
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
            context.telemetry.record_commit(chain.id, calls, events, "success", started.elapsed());
            if context.sink.enabled() {
                match SinkBatch::new(chain, commit.block_number, &commit.monitors, &commit.results)
                {
                    Ok(Some(batch)) => context.sink.submit(batch),
                    Ok(None) => {}
                    Err(error) => tracing::warn!(
                        chain_id = chain.id,
                        block_number = commit.block_number,
                        %error,
                        "failed to encode committed sink batch"
                    ),
                }
            }
            for monitor_index in prepared.monitor_indices {
                let cursor = progress
                    .get_mut(monitor_index)
                    .ok_or_else(|| anyhow::anyhow!("block plan references unknown monitor"))?;
                *cursor = Some(prepared.block_number);
            }
            Ok(CommitOutcome::Committed(commit.results.len()))
        }
        Err(error) => {
            context.telemetry.record_commit(chain.id, calls, events, "error", started.elapsed());
            Err(error)
        }
    }
}

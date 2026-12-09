use std::sync::Arc;

use crate::monitor::Monitor;
use crate::{BlockNumber, Chain, ChainId, DecodedResult, Target};
use alloy::primitives::{Address, TxHash};

pub trait Sink: Send + Sync {
    fn enabled(&self) -> bool {
        true
    }

    fn submit(&self, batch: SinkBatch);

    fn shutdown(&self) {}
}

#[derive(Default)]
pub struct NoopSink;

impl Sink for NoopSink {
    fn enabled(&self) -> bool {
        false
    }

    fn submit(&self, _: SinkBatch) {}
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SinkBatch {
    pub version: u8,
    pub chain_id: ChainId,
    pub block_number: BlockNumber,
    pub results: Vec<SinkResult>,
}

impl SinkBatch {
    pub fn new(
        chain: Chain,
        block_number: BlockNumber,
        monitors: &[Arc<Monitor>],
        results: &[DecodedResult],
    ) -> anyhow::Result<Option<Self>> {
        if results.is_empty() {
            return Ok(None);
        }
        let results = results
            .iter()
            .map(|result| match result {
                DecodedResult::Call(call) => {
                    let monitor = monitors
                        .iter()
                        .find(|monitor| monitor.id == call.monitor_id)
                        .ok_or_else(|| {
                            anyhow::anyhow!("result references unknown monitor {}", call.monitor_id)
                        })?;
                    let Target::Call(target) = &monitor.target else {
                        anyhow::bail!("call result references event monitor")
                    };
                    Ok(SinkResult::Call {
                        monitor_id: call.monitor_id.get(),
                        tx_hash: call.transaction_hash,
                        from: call.from,
                        to: call.to,
                        params: super::storage::canonical_params(&target.inputs, &call.params)?,
                    })
                }
                DecodedResult::Event(event) => {
                    let monitor = monitors
                        .iter()
                        .find(|monitor| monitor.id == event.monitor_id)
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "result references unknown monitor {}",
                                event.monitor_id
                            )
                        })?;
                    let Target::Event(target) = &monitor.target else {
                        anyhow::bail!("event result references call monitor")
                    };
                    Ok(SinkResult::Event {
                        monitor_id: event.monitor_id.get(),
                        tx_hash: event.transaction_hash,
                        emitter: target.address,
                        log_index: event.log_index,
                        params: super::storage::canonical_params(&target.params, &event.params)?,
                    })
                }
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Some(Self { version: 1, chain_id: chain.id, block_number, results }))
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SinkResult {
    Call {
        monitor_id: u64,
        tx_hash: TxHash,
        from: Address,
        to: Address,
        params: serde_json::Value,
    },
    Event {
        monitor_id: u64,
        tx_hash: TxHash,
        emitter: Address,
        log_index: u64,
        params: serde_json::Value,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suppresses_empty_sink_batches() {
        assert!(SinkBatch::new(Chain::new(1), 10, &[], &[]).unwrap().is_none());
    }
}

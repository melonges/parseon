use std::time::Duration;

use anyhow::Context;

use crate::ports::{BlockSource, LogTarget, NewMonitor};
use crate::services::MonitorService;
use crate::views::HistoryProbe;
use crate::{BlockRef, Target};

impl MonitorService {
    pub(crate) async fn history_probe(
        &self,
        monitor: &NewMonitor,
        first: Option<u64>,
        head: u64,
    ) -> HistoryProbe {
        let mut probe = HistoryProbe {
            status: "nothing_pending",
            source: None,
            dataset: None,
            block_number: first,
            block_hash: None,
            checked: None,
        };
        let Some(first) = first else { return probe };
        let sample = async {
            let registered = self.storage.get_chain(monitor.chain).await?;
            let source = self.sources.connect(&registered.rpc_url)?;
            let finalized = source.finalized_ref(monitor.chain).await?;
            let head = head.min(finalized.number);
            anyhow::ensure!(first <= head, "sample height exceeds endpoint finality");
            probe.dataset = source.historical_dataset(monitor.chain, &monitor.target, first, head);
            anyhow::ensure!(source.chain_id().await? == monitor.chain.id, "different chain");
            let anchor = registered.anchor.context("chain lacks verified anchor")?;
            anchor.verify(source.as_ref(), monitor.chain, head).await?;
            if let Some(published) = self.storage.published_boundary(monitor.chain).await? {
                published.verify(source.as_ref(), head).await?;
            }
            let block = source.block_ref(monitor.chain, first).await?;
            let (strategy, checked, status) = match &monitor.target {
                Target::AddressActivity(_) => {
                    let full = source.fetch_block(first).await?;
                    block.verify_observation(full.block_ref(block.chain))?;
                    let _receipts =
                        crate::activity::receipts(source.as_ref(), &full, block).await?;
                    ("json-rpc", "full_block_and_all_receipts", "sampled")
                }
                Target::Event(event) => {
                    let target = LogTarget::new(event.address, event.topic0);
                    let strategy = source.probe_event_history(block, target, probe.dataset).await?;
                    (strategy, "header_and_hash_pinned_logs", "sampled")
                }
                Target::Call(target) => sample_call(source.as_ref(), block, target).await?,
            };
            probe.block_hash = Some(block.hash);
            probe.source = Some(strategy);
            probe.checked = Some(checked);
            Ok::<_, anyhow::Error>(status)
        };
        probe.status = match tokio::time::timeout(Duration::from_secs(8), sample).await {
            Ok(Ok(status)) => status,
            Ok(Err(error)) => failure_status(&error),
            Err(_) => "timeout",
        };
        probe
    }
}

async fn sample_call(
    source: &dyn BlockSource,
    expected: BlockRef,
    target: &crate::CallTarget,
) -> anyhow::Result<(&'static str, &'static str, &'static str)> {
    let block = source.fetch_block(expected.number).await?;
    anyhow::ensure!(
        block.block_ref(expected.chain) == expected,
        "full block disagrees with header"
    );
    let tx = block
        .transactions
        .iter()
        .find(|tx| {
            tx.to == Some(target.address) && tx.input.starts_with(target.selector.as_slice())
        })
        .or_else(|| block.transactions.iter().find(|tx| tx.to.is_some()));
    let Some(tx) = tx else {
        return Ok(("json-rpc", "full_block_without_call_transactions", "partial"));
    };
    let outcomes =
        source.fetch_execution_outcomes(expected, block.transaction_count, &[tx.hash]).await?;
    anyhow::ensure!(
        matches!(&*outcomes, [outcome] if outcome.transaction_hash == tx.hash && outcome.transaction_index == tx.transaction_index),
        "receipt disagrees with full transaction"
    );
    Ok(("json-rpc", "full_block_and_one_receipt", "sampled"))
}

fn failure_status(error: &anyhow::Error) -> &'static str {
    if error.chain().any(|cause| {
        let message = cause.to_string().to_ascii_lowercase();
        [
            "pruned",
            "missing trie node",
            "historical state unavailable",
            "historical state is not available",
        ]
        .iter()
        .any(|text| message.contains(text))
    }) {
        "pruned"
    } else {
        "unavailable"
    }
}

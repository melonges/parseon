use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use alloy::network::BlockResponse;
use alloy::providers::Provider;
use alloy::rpc::types::Filter;
use anyhow::Context;
use futures_util::{StreamExt, stream};
use parseon_core::activity::TOKEN_EVENT_TOPICS;
use parseon_core::ports::{BlockRange, LogQuery};
use parseon_core::{Address, B256, Chain, CheckpointMismatch, SourceLog, Target};

use super::JsonRpcBlockSource;
use crate::etherscan::{Candidate, Etherscan};

pub(super) const ETHERSCAN: &str = "etherscan-v2+rpc";
const MIN_TX_HEIGHTS: u64 = 16;
const EXPLORER_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub struct EtherscanConfig {
    pub client: Arc<Etherscan>,
    pub events: bool,
    pub calls: bool,
    pub activity: bool,
}

impl EtherscanConfig {
    pub(super) fn supports(&self, chain: Chain, target: &Target) -> bool {
        self.client.supports(chain)
            && match target {
                Target::Call(_) => self.calls,
                Target::AddressActivity(_) => self.activity,
                Target::Event(_) => self.events,
            }
    }
}

impl JsonRpcBlockSource {
    pub(super) fn is_historical(&self, range: BlockRange) -> bool {
        self.observed_head.load(Ordering::Relaxed).saturating_sub(range.end())
            >= crate::archive::LIVE_DEPTH
    }

    pub(super) fn report_range(
        &self,
        chain: Chain,
        range: BlockRange,
        target: &'static str,
        source: &'static str,
    ) {
        self.telemetry.record_backfill(chain.id, target, source);
        tracing::info!(
            chain_id = chain.id,
            from = range.start(),
            to = range.end(),
            target,
            source,
            "historical range source"
        );
    }

    pub(super) async fn explorer_range<T>(
        &self,
        chain: Chain,
        range: BlockRange,
        target: &'static str,
        read: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<Option<T>> {
        match tokio::time::timeout(EXPLORER_TIMEOUT, read).await {
            Ok(Ok(value)) => {
                self.report_range(chain, range, target, ETHERSCAN);
                Ok(Some(value))
            }
            Ok(Err(error)) if error.is::<CheckpointMismatch>() => Err(error),
            _ => {
                self.report_range(chain, range, target, "json-rpc-fallback");
                Ok(None)
            }
        }
    }

    pub(super) async fn explorer_logs(
        &self,
        client: &Etherscan,
        chain: Chain,
        query: &LogQuery,
    ) -> anyhow::Result<Vec<SourceLog>> {
        let end = query.range().end();
        client.check_head(chain, end).await?;
        let logs = client.logs(chain, query).await?;
        let mut heights = BTreeSet::from([end]);
        for log in &logs {
            heights.insert(log.block_number.context("missing explorer log height")?);
        }
        let heights: Vec<_> = heights.into_iter().collect();
        for run in heights.chunk_by(|a, b| a.checked_add(1) == Some(*b)) {
            let from = run[0];
            let to = run[run.len() - 1];
            let range = BlockRange::new(from, to).context("invalid verification range")?;
            let verify = LogQuery::new(range, query.targets().to_vec());
            let rpc = self.rpc_logs(verify, None).await?;
            let start = logs.partition_point(|log| log.block_number < Some(from));
            let stop = logs.partition_point(|log| log.block_number <= Some(to));
            anyhow::ensure!(rpc == logs[start..stop], "explorer and RPC logs disagree");
        }
        Ok(logs)
    }

    pub(super) async fn transaction_backfill(
        &self,
        chain: Chain,
        range: BlockRange,
        targets: &[&Target],
    ) -> anyhow::Result<Option<BTreeSet<u64>>> {
        if !self.is_historical(range) {
            return Ok(None);
        }
        let Some(config) = self.etherscan.as_ref().filter(|config| {
            self.chain_id.get() == Some(&chain.id)
                && range.end() - range.start() >= MIN_TX_HEIGHTS - 1
                && !targets.is_empty()
                && targets.iter().all(|target| config.supports(chain, target))
        }) else {
            self.report_range(chain, range, "transactions", "json-rpc");
            return Ok(None);
        };
        let mut addresses = BTreeMap::<Address, bool>::new();
        for target in targets {
            match target {
                Target::Call(call) => {
                    addresses.entry(call.address).or_default();
                }
                Target::AddressActivity(address) => {
                    addresses.insert(*address, true);
                }
                Target::Event(_) => {}
            }
        }
        self.explorer_range(
            chain,
            range,
            "transactions",
            self.explorer_transactions(&config.client, chain, range, addresses),
        )
        .await
    }

    async fn explorer_transactions(
        &self,
        client: &Etherscan,
        chain: Chain,
        range: BlockRange,
        addresses: BTreeMap<Address, bool>,
    ) -> anyhow::Result<BTreeSet<u64>> {
        anyhow::ensure!(!addresses.is_empty(), "no transaction targets");
        client.check_head(chain, range.end()).await?;
        let mut activity = Vec::new();
        let mut by_block = BTreeMap::<u64, Vec<Candidate>>::new();
        for (address, transfers) in addresses {
            let rows = client.transactions(chain, range, address, transfers).await?;
            for candidate in rows {
                by_block.entry(candidate.number).or_default().push(candidate);
            }
            if transfers {
                activity.push(address);
            }
        }
        if !activity.is_empty() {
            self.activity_candidates(range, activity, &mut by_block).await?;
        }
        let width = range.end() - range.start() + 1;
        anyhow::ensure!(
            u64::try_from(by_block.len())?.saturating_mul(3) < width,
            "dense activity requires a full scan"
        );
        let mut checks = stream::iter(
            by_block
                .into_iter()
                .map(|(height, candidates)| self.verify_candidates(height, candidates)),
        )
        .buffer_unordered(self.request_concurrency.min(4));
        let mut heights = BTreeSet::new();
        while let Some(verified) = checks.next().await {
            heights.insert(verified?);
        }
        Ok(heights)
    }

    async fn activity_candidates(
        &self,
        range: BlockRange,
        addresses: Vec<Address>,
        by_block: &mut BTreeMap<u64, Vec<Candidate>>,
    ) -> anyhow::Result<()> {
        let words: Vec<B256> = addresses.iter().map(Address::into_word).collect();
        let mut filters = vec![Filter::new().address(addresses)];
        for position in 1..=3 {
            let mut filter = Filter::new().event_signature(TOKEN_EVENT_TOPICS.to_vec());
            filter.topics[position] = words.clone().into();
            filters.push(filter);
        }
        for filter in filters {
            for log in self.adaptive_filter_logs(range, filter, None).await? {
                let number = log.block_number.context("missing activity log height")?;
                anyhow::ensure!(
                    !log.removed
                        && log.log_index.is_some()
                        && (range.start()..=range.end()).contains(&number),
                    "invalid activity log"
                );
                by_block.entry(number).or_default().push(Candidate {
                    number,
                    hash: log.transaction_hash.context("missing activity transaction hash")?,
                    block_hash: Some(log.block_hash),
                    index: Some(log.transaction_index),
                });
            }
        }
        Ok(())
    }

    pub(super) async fn verify_candidates(
        &self,
        height: u64,
        candidates: Vec<Candidate>,
    ) -> anyhow::Result<u64> {
        self.observed("header", "verify_transactions", async {
            let block = self
                .provider
                .get_block_by_number(height.into())
                .await?
                .context("missing candidate header")?;
            anyhow::ensure!(block.header().number == height, "candidate height mismatch");
            let hashes: Vec<_> = block.transactions().hashes().collect();
            for candidate in candidates {
                let present = match candidate.index {
                    Some(index) => hashes.get(usize::try_from(index)?) == Some(&candidate.hash),
                    None => hashes.contains(&candidate.hash),
                };
                anyhow::ensure!(
                    present && candidate.block_hash.is_none_or(|hash| hash == block.header().hash),
                    "candidate does not match the RPC block"
                );
            }
            Ok(height)
        })
        .await
    }
}

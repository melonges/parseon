mod backfill;

pub use backfill::EtherscanConfig;

use std::collections::BTreeMap;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use alloy::eips::BlockNumberOrTag;
use alloy::network::AnyNetwork;
use alloy::network::BlockResponse;
use alloy::providers::{Provider, RootProvider};
use alloy::rpc::client::RpcClient;
use alloy::rpc::types::Filter;
use alloy::transports::http::reqwest::Client;
use anyhow::Context;
use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use tokio::sync::{OwnedRwLockReadGuard, RwLock, Semaphore, SemaphorePermit};

use crate::adaptive::{LogWidth, ReceiptCosts, ReceiptWork, Receipts};
use crate::fetch;
use crate::transport::RotatingHttp;
use parseon_core::activity::SourceReceipt;
use parseon_core::ports::{
    BlockRange, BlockSource, BlockSourceFactory, BlockSourceRequestError, InFlightGuard, LogQuery,
    LogTarget, NoopTelemetry, Telemetry,
};
use parseon_core::{
    BlockNumber, BlockRef, Chain, ChainId, ExecutionOutcome, SourceBlock, SourceLog, TxHash, Url,
};

pub(crate) type HttpProvider = RootProvider<AnyNetwork>;

const CAPABILITY_UNKNOWN: u8 = 0;
const CAPABILITY_SUPPORTED: u8 = 1;
const CAPABILITY_UNSUPPORTED: u8 = 2;

#[derive(Debug, Clone)]
pub struct RpcConfig {
    pub etherscan: Option<EtherscanConfig>,
    pub credit_count_header: Option<alloy::transports::http::reqwest::header::HeaderName>,
    pub sqd_archive: bool,
    pub sqd_overlap: NonZeroU64,
    pub request_concurrency: NonZeroUsize,
    pub batch_size: NonZeroUsize,
}

impl Default for RpcConfig {
    fn default() -> Self {
        Self {
            etherscan: None,
            credit_count_header: None,
            sqd_archive: false,
            sqd_overlap: NonZeroU64::new(4).expect("4 is non-zero"),
            request_concurrency: NonZeroUsize::new(16).expect("16 is non-zero"),
            batch_size: NonZeroUsize::new(20).expect("20 is non-zero"),
        }
    }
}

pub struct JsonRpcBlockSource {
    etherscan: Option<EtherscanConfig>,
    receipt_costs: parking_lot::Mutex<ReceiptCosts>,
    log_widths: [parking_lot::Mutex<LogWidth>; 64],
    archive: Option<Arc<dyn parseon_core::ports::source::HistoricalLogSource>>,
    sqd_overlap: NonZeroU64,
    observed_head: AtomicU64,
    generation: Arc<RwLock<u64>>,
    provider: HttpProvider,
    transport: Option<RotatingHttp>,
    request_concurrency: usize,
    batch_size: usize,
    permits: Semaphore,
    chain_id: OnceLock<ChainId>,
    batch_capability: AtomicU8,
    block_receipts_capability: AtomicU8,
    telemetry: Arc<dyn Telemetry>,
}

#[derive(Clone)]
pub struct JsonRpcBlockSourceFactory {
    config: RpcConfig,
    telemetry: Arc<dyn Telemetry>,
}

impl Default for JsonRpcBlockSourceFactory {
    fn default() -> Self {
        Self::new(RpcConfig::default(), Arc::new(NoopTelemetry))
    }
}

impl JsonRpcBlockSourceFactory {
    #[must_use]
    pub fn new(config: RpcConfig, telemetry: Arc<dyn Telemetry>) -> Self {
        Self { config, telemetry }
    }
}

impl BlockSourceFactory for JsonRpcBlockSourceFactory {
    fn historical_source(
        &self,
        chain: Chain,
        target: &parseon_core::Target,
        start: BlockNumber,
        head: BlockNumber,
    ) -> &'static str {
        if self.config.etherscan.as_ref().is_some_and(|config| config.supports(chain, target))
            && head.saturating_sub(start) >= crate::archive::LIVE_DEPTH
        {
            backfill::ETHERSCAN
        } else if self.config.sqd_archive
            && crate::archive::dataset(chain).is_some()
            && matches!(target, parseon_core::Target::Event(_))
            && head.saturating_sub(start) >= crate::archive::LIVE_DEPTH
        {
            "sqd-finalized-events+rpc"
        } else {
            "json-rpc"
        }
    }

    fn connect(&self, rpc_url: &Url) -> anyhow::Result<Arc<dyn BlockSource>> {
        Ok(Arc::new(JsonRpcBlockSource::connect(rpc_url, &self.config, self.telemetry.clone())?))
    }
}

impl JsonRpcBlockSource {
    pub fn connect(
        rpc_url: &Url,
        config: &RpcConfig,
        telemetry: Arc<dyn Telemetry>,
    ) -> anyhow::Result<Self> {
        let (provider, transport) =
            build(rpc_url, config.credit_count_header.clone(), telemetry.clone())?;
        let mut source = Self::with_transport(provider, Some(transport), config, telemetry);
        if config.sqd_archive {
            source.archive = Some(Arc::new(crate::archive::SqdArchive::new()?));
        }
        Ok(source)
    }

    #[cfg(test)]
    fn with_provider(
        provider: HttpProvider,
        config: &RpcConfig,
        telemetry: Arc<dyn Telemetry>,
    ) -> Self {
        Self::with_transport(provider, None, config, telemetry)
    }

    fn with_transport(
        provider: HttpProvider,
        transport: Option<RotatingHttp>,
        config: &RpcConfig,
        telemetry: Arc<dyn Telemetry>,
    ) -> Self {
        let request_concurrency = config.request_concurrency.get();
        Self {
            etherscan: config.etherscan.clone(),
            generation: Arc::new(RwLock::new(0)),
            provider,
            transport,
            request_concurrency,
            batch_size: config.batch_size.get(),
            archive: None,
            sqd_overlap: config.sqd_overlap,
            receipt_costs: parking_lot::Mutex::default(),
            log_widths: std::array::from_fn(|_| parking_lot::Mutex::default()),
            observed_head: AtomicU64::new(0),
            permits: Semaphore::new(request_concurrency),
            chain_id: OnceLock::new(),
            batch_capability: AtomicU8::new(CAPABILITY_UNKNOWN),
            block_receipts_capability: AtomicU8::new(CAPABILITY_UNKNOWN),
            telemetry,
        }
    }

    async fn acquire(&self) -> anyhow::Result<SemaphorePermit<'_>> {
        let started = Instant::now();
        let permit = self.permits.acquire().await?;
        if let Some(chain) = self.chain_id.get() {
            self.telemetry.rpc_wait(*chain, "permit", started.elapsed());
        }
        Ok(permit)
    }

    async fn observed<T, F>(
        &self,
        operation: &'static str,
        strategy: &'static str,
        future: F,
    ) -> anyhow::Result<T>
    where
        F: Future<Output = anyhow::Result<T>>,
    {
        let _permit = self.acquire().await?;
        let chain_id = self.chain_id.get().copied();
        let _in_flight =
            chain_id.map(|chain_id| InFlightGuard::new(self.telemetry.as_ref(), chain_id, "rpc"));
        let started = Instant::now();
        let result = future.await;
        if let Some(chain_id) = chain_id {
            self.telemetry.record_rpc(
                chain_id,
                operation,
                strategy,
                if result.is_ok() { "success" } else { "error" },
                started.elapsed(),
            );
        }
        result
    }

    async fn single_receipts<T>(
        &self,
        block: BlockRef,
        transaction_hashes: &[TxHash],
        decode: fetch::ReceiptDecoder<T>,
    ) -> anyhow::Result<Vec<T>> {
        let mut receipts =
            stream::iter(transaction_hashes.iter().copied().map(|transaction_hash| {
                self.observed(
                    "receipts",
                    "single",
                    fetch::fetch_receipt(&self.provider, transaction_hash, block, decode),
                )
            }))
            .buffered(self.request_concurrency);
        let mut out = Vec::with_capacity(transaction_hashes.len());
        while let Some(receipt) = receipts.next().await {
            out.push(receipt?);
        }
        Ok(out)
    }

    async fn batched_receipts<T>(
        &self,
        block: BlockRef,
        transaction_hashes: &[TxHash],
        decode: fetch::ReceiptDecoder<T>,
    ) -> anyhow::Result<Vec<T>> {
        let starts = (0..transaction_hashes.len()).step_by(self.batch_size);
        let mut batches = stream::iter(starts.map(|start| {
            let end = start.saturating_add(self.batch_size).min(transaction_hashes.len());
            let chunk = &transaction_hashes[start..end];
            self.observed(
                "receipts",
                "batch",
                fetch::fetch_receipt_batch(&self.provider, block, chunk, decode),
            )
        }))
        .buffered(self.request_concurrency);
        let mut out = Vec::with_capacity(transaction_hashes.len());
        while let Some(batch) = batches.next().await {
            out.extend(batch?);
        }
        Ok(out)
    }

    async fn try_batched_receipts<T>(
        &self,
        block: BlockRef,
        transaction_hashes: &[TxHash],
        decode: fetch::ReceiptDecoder<T>,
    ) -> anyhow::Result<Option<Vec<T>>> {
        if transaction_hashes.len() <= 1
            || self.batch_capability.load(Ordering::Relaxed) == CAPABILITY_UNSUPPORTED
        {
            return Ok(None);
        }
        match self.batched_receipts(block, transaction_hashes, decode).await {
            Ok(receipts) => {
                self.batch_capability.store(CAPABILITY_SUPPORTED, Ordering::Relaxed);
                Ok(Some(receipts))
            }
            Err(error) if unsupported_batch(&error) => {
                self.batch_capability.store(CAPABILITY_UNSUPPORTED, Ordering::Relaxed);
                tracing::debug!(
                    chain_id = ?self.chain_id.get(),
                    "RPC batching unavailable; falling back"
                );
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn optimized_receipts(
        &self,
        block: BlockRef,
        transaction_count: usize,
        transaction_hashes: &[TxHash],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        if transaction_hashes.is_empty() {
            return Ok(Vec::new());
        }
        anyhow::ensure!(
            transaction_hashes.len() <= transaction_count,
            "more receipt candidates than transactions in block"
        );
        if transaction_hashes.len() == 1 {
            return self.single_receipts(block, transaction_hashes, fetch::receipt_outcome).await;
        }

        let can_batch = self.batch_capability.load(Ordering::Relaxed) != CAPABILITY_UNSUPPORTED;
        let work = ReceiptWork::new(
            transaction_count,
            transaction_hashes.len(),
            self.batch_size,
            can_batch,
        );
        if self.block_receipts_capability.load(Ordering::Relaxed) != CAPABILITY_UNSUPPORTED
            && self.receipt_costs.lock().prefer_block(&work)
        {
            let started = Instant::now();
            let block_receipts = self
                .observed("receipts", "block_receipts", async {
                    fetch::fetch_block_receipts(
                        &self.provider,
                        block,
                        transaction_count,
                        transaction_hashes,
                    )
                    .await
                })
                .await;
            match block_receipts {
                Ok(receipts) => {
                    self.block_receipts_capability.store(CAPABILITY_SUPPORTED, Ordering::Relaxed);
                    self.receipt_costs.lock().observe(
                        Receipts::WholeBlock,
                        &work,
                        started.elapsed(),
                    );
                    return Ok(receipts);
                }
                Err(error) if block_receipts_unavailable(&error) => {
                    self.block_receipts_capability.store(CAPABILITY_UNSUPPORTED, Ordering::Relaxed);
                    tracing::debug!(
                        chain_id = ?self.chain_id.get(),
                        "block receipt optimization unavailable; falling back"
                    );
                }
                Err(error) => return Err(error),
            }
        }

        let started = Instant::now();
        if let Some(receipts) =
            self.try_batched_receipts(block, transaction_hashes, fetch::receipt_outcome).await?
        {
            self.receipt_costs.lock().observe(Receipts::Targeted, &work, started.elapsed());
            return Ok(receipts);
        }
        let started = Instant::now();
        let outcomes =
            self.single_receipts(block, transaction_hashes, fetch::receipt_outcome).await?;
        let work =
            ReceiptWork::new(transaction_count, transaction_hashes.len(), self.batch_size, false);
        self.receipt_costs.lock().observe(Receipts::Targeted, &work, started.elapsed());
        Ok(outcomes)
    }

    async fn rpc_logs(
        &self,
        query: LogQuery,
        boundary: Option<BlockRef>,
    ) -> anyhow::Result<Vec<SourceLog>> {
        let expected = query.block().or(boundary);
        let range = query.range();
        let logs = self.adaptive_logs(query).await.map_err(source_request_error)?;
        for group in logs.chunk_by(|a, b| a.block_number == b.block_number) {
            let number = group[0].block_number.context("finalized log is missing block number")?;
            anyhow::ensure!(
                (range.start()..=range.end()).contains(&number),
                "log outside requested range"
            );
            self.observed("header", "verify_logs", async {
                let block = self.provider.get_block_by_number(number.into()).await?
                    .with_context(|| format!("block {number} not found"))?;
                anyhow::ensure!(block.header().number == number, "log header height mismatch");
                if let Some(expected) = expected.filter(|pin| pin.number == number) {
                    expected.verify_observation(BlockRef { chain: expected.chain, number, hash: block.header().hash, parent_hash: block.header().parent_hash })?;
                }
                let transactions: Vec<_> = block.transactions().hashes().collect();
                for log in group {
                    let index = usize::try_from(log.transaction_index)?;
                    let tx = log.transaction_hash.context("finalized log is missing transaction hash")?;
                    anyhow::ensure!(!log.removed && log.block_hash == block.header().hash && transactions.get(index) == Some(&tx),
                        "log does not belong to its claimed finalized block {number} and transaction {tx}");
                }
                Ok(())
            }).await.map_err(source_request_error)?;
        }
        Ok(logs)
    }

    async fn archive_logs(
        &self,
        source: &dyn parseon_core::ports::source::HistoricalLogSource,
        chain: Chain,
        query: &LogQuery,
    ) -> anyhow::Result<Vec<SourceLog>> {
        let end = query.range().end();
        let mut next = query.range().start();
        let mut rows = Vec::new();
        let mut previous_hash = None;
        loop {
            let remaining = BlockRange::new(next, end).context("invalid historical log range")?;
            let subquery = LogQuery::new(remaining, query.targets().to_vec());
            let mut page = self.observed("logs", "sqd", source.read_page(chain, &subquery)).await?;
            anyhow::ensure!(
                Some(page.source) == source.dataset(chain)
                    && page.first.chain == chain
                    && page.last.chain == chain
                    && page.first.number == next
                    && (next..=end).contains(&page.last.number),
                "invalid historical page coverage"
            );
            anyhow::ensure!(
                previous_hash.is_none_or(|hash| hash == page.first.parent_hash),
                "archive page parent disagrees with previous boundary"
            );
            let boundary = self.block_ref(chain, page.last.number).await?;
            anyhow::ensure!(
                boundary == page.last,
                "archive and RPC boundary hashes disagree at {}",
                boundary.number
            );
            let overlap_start =
                page.last.number.saturating_sub(self.sqd_overlap.get() - 1).max(next);
            let overlap =
                BlockRange::new(overlap_start, page.last.number).context("invalid overlap")?;
            let rpc = self
                .rpc_logs(LogQuery::new(overlap, query.targets().to_vec()), Some(boundary))
                .await?;
            let start = page.logs.partition_point(|log| log.block_number < Some(overlap_start));
            anyhow::ensure!(page.logs[start..] == rpc, "archive and RPC overlap logs disagree");
            rows.append(&mut page.logs);
            if page.last.number == end {
                return Ok(rows);
            }
            previous_hash = Some(page.last.hash);
            next = page.last.number.checked_add(1).context("archive position overflow")?;
        }
    }

    async fn adaptive_logs(&self, query: LogQuery) -> anyhow::Result<Vec<SourceLog>> {
        if query.is_empty() {
            return Ok(Vec::new());
        }
        let pinned = query.block();
        let (range, targets) = query.into_parts();
        let mut queries = stream::iter(
            exact_log_filters(&targets)
                .into_iter()
                .map(|filter| self.adaptive_filter_logs(range, filter, pinned)),
        )
        .buffer_unordered(self.request_concurrency);
        let mut logs = Vec::new();
        while let Some(fetched) = queries.next().await {
            logs.extend(fetched?);
        }
        logs.sort_unstable_by_key(|log| (log.block_number, log.log_index));
        Ok(logs)
    }

    async fn adaptive_filter_logs(
        &self,
        requested: BlockRange,
        filter: Filter,
        pinned: Option<BlockRef>,
    ) -> anyhow::Result<Vec<SourceLog>> {
        let learned = &self.log_widths[width_bucket(&filter)];
        let mut pending = vec![(requested, filter)];
        let mut logs = Vec::new();
        while let Some((mut range, mut filter)) = pending.pop() {
            let width = learned.lock().limit;
            let stop = range.start().saturating_add(width - 1);
            if stop < range.end() {
                pending.push((
                    BlockRange::new(stop + 1, range.end()).expect("ordered remainder"),
                    filter.clone(),
                ));
                range = BlockRange::new(range.start(), stop).expect("positive width");
            }
            let strategy = if range.start() == range.end() { "single" } else { "range" };
            filter.block_option = pinned
                .map_or_else(|| (range.start()..=range.end()).into(), |block| block.hash.into());
            let start = Instant::now();
            let attempt =
                self.observed("logs", strategy, fetch::fetch_logs(&self.provider, &filter)).await;
            match attempt {
                Ok(mut fetched) => {
                    let span = range.end().saturating_sub(range.start()).saturating_add(1);
                    let bytes = fetched
                        .iter()
                        .map(|log| log.data.len() + 32 * log.topics.len() + 128)
                        .sum::<usize>();
                    learned.lock().success(span, bytes, start.elapsed());
                    logs.append(&mut fetched);
                }
                Err(error) if log_range_limited(&error) && range.start() < range.end() => {
                    let half = range.start().midpoint(range.end()) - range.start() + 1;
                    learned.lock().shrink(half);
                    pending.push((range, filter));
                }
                Err(error)
                    if log_range_limited(&error)
                        || (pinned.is_some()
                            && rpc_error_response(&error).is_some_and(|(code, message, _)| {
                                code == -32602 || message.to_ascii_lowercase().contains("blockhash")
                            })) =>
                {
                    if let Some((left, right)) = split_targets(&filter) {
                        pending.push((range, right));
                        pending.push((range, left));
                    } else {
                        let found = self.observed("logs", "block_receipts", fetch::logs_from_receipts(&self.provider,range.start(),&filter,pinned))
                            .await.with_context(||format!("log query limit exceeded for single block {}; receipt reconciliation failed",range.start()))?;
                        logs.extend(found);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Ok(logs)
    }
}

fn width_bucket(filter: &Filter) -> usize {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut addresses = filter.address.iter().collect::<Vec<_>>();
    addresses.sort_unstable();
    let mut hasher = DefaultHasher::new();
    addresses.hash(&mut hasher);
    for position in &filter.topics {
        let mut topics = position.iter().collect::<Vec<_>>();
        topics.sort_unstable();
        topics.hash(&mut hasher);
    }
    usize::from(hasher.finish().to_le_bytes()[0] % 64)
}

fn split_targets(filter: &Filter) -> Option<(Filter, Filter)> {
    if filter.address.len() > 1 {
        let addresses = filter.address.iter().copied().collect::<Vec<_>>();
        let (left, right) = addresses.split_at(addresses.len() / 2);
        Some((filter.clone().address(left.to_vec()), filter.clone().address(right.to_vec())))
    } else if filter.topics[0].len() > 1 {
        let topics = filter.topics[0].iter().copied().collect::<Vec<_>>();
        let (left, right) = topics.split_at(topics.len() / 2);
        Some((
            filter.clone().event_signature(left.to_vec()),
            filter.clone().event_signature(right.to_vec()),
        ))
    } else {
        None
    }
}

fn exact_log_filters(targets: &[LogTarget]) -> Vec<Filter> {
    let mut groups = BTreeMap::<_, Vec<LogTarget>>::new();
    for target in targets {
        groups.entry(target.indexed).or_default().push(*target);
    }
    groups
        .into_iter()
        .flat_map(|(constraints, targets)| {
            address_signature_filters(&targets).into_iter().map(move |mut filter| {
                for (position, value) in constraints.0.iter().enumerate() {
                    if let Some(topic) = value {
                        filter.topics[position + 1] = (*topic).into();
                    }
                }
                filter
            })
        })
        .collect()
}

fn address_signature_filters(targets: &[LogTarget]) -> Vec<Filter> {
    let mut by_address = BTreeMap::<_, Vec<_>>::new();
    let mut by_topic = BTreeMap::<_, Vec<_>>::new();
    for target in targets {
        by_address.entry(target.address()).or_default().push(target.topic0());
        by_topic.entry(target.topic0()).or_default().push(target.address());
    }
    if by_address.len() <= by_topic.len() {
        by_address
            .into_iter()
            .map(|(address, topic0s)| Filter::new().address(address).event_signature(topic0s))
            .collect()
    } else {
        by_topic
            .into_iter()
            .map(|(topic0, addresses)| Filter::new().address(addresses).event_signature(topic0))
            .collect()
    }
}

#[async_trait]
impl BlockSource for JsonRpcBlockSource {
    fn rpc_endpoint(&self) -> Option<Url> {
        self.transport.as_ref().map(RotatingHttp::url)
    }

    fn historical_dataset(
        &self,
        chain: Chain,
        target: &parseon_core::Target,
        start: u64,
        head: u64,
    ) -> Option<&'static str> {
        if self.etherscan.as_ref().is_some_and(|config| config.supports(chain, target)) {
            return None;
        }
        if matches!(target, parseon_core::Target::Event(_))
            && head.saturating_sub(start) >= crate::archive::LIVE_DEPTH
        {
            self.archive.as_ref().and_then(|archive| archive.dataset(chain))
        } else {
            None
        }
    }

    async fn probe_event_history(
        &self,
        block: BlockRef,
        target: LogTarget,
        dataset: Option<&str>,
    ) -> anyhow::Result<&'static str> {
        let query = LogQuery::at_block(block, vec![target]);
        let rpc = self.rpc_logs(query.clone(), None).await?;
        if let Some(dataset) = dataset
            && let Some(archive) = &self.archive
        {
            if let Ok(page) =
                self.observed("logs", "sqd_probe", archive.read_page(block.chain, &query)).await
                && page.source == dataset
                && page.first == block
                && page.last == block
                && page.logs == rpc
            {
                return Ok("sqd-finalized-events+rpc");
            }
            return Ok("json-rpc-fallback");
        }
        Ok("json-rpc")
    }

    async fn pin_generation(&self) -> Option<OwnedRwLockReadGuard<u64>> {
        Some(self.generation.clone().read_owned().await)
    }

    async fn block_ref(&self, chain: Chain, number: BlockNumber) -> anyhow::Result<BlockRef> {
        self.observed("header", "single", async {
            let block = self
                .provider
                .get_block_by_number(number.into())
                .await?
                .with_context(|| format!("block {number} not found"))?;
            anyhow::ensure!(
                block.header().number == number,
                "source returned an unexpected block height"
            );
            Ok(BlockRef {
                chain,
                number,
                hash: block.header().hash,
                parent_hash: block.header().parent_hash,
            })
        })
        .await
        .map_err(source_request_error)
    }

    async fn chain_id(&self) -> anyhow::Result<u64> {
        let _permit = self.acquire().await?;
        let started = Instant::now();
        let result = chain_id(&self.provider).await;
        match result {
            Ok(chain_id) => {
                let _cached_chain_id = self.chain_id.get_or_init(|| chain_id);
                if let Some(transport) = &self.transport {
                    transport.set_chain_id(chain_id);
                }
                self.telemetry.record_rpc(
                    chain_id,
                    "chain_id",
                    "single",
                    "success",
                    started.elapsed(),
                );
                Ok(chain_id)
            }
            Err(error) => Err(source_request_error(error)),
        }
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        let head = self
            .observed("finalized_head", "single", async { finalized_number(&self.provider).await })
            .await
            .map_err(source_request_error)?;
        self.observed_head.store(head, Ordering::Relaxed);
        Ok(head)
    }

    async fn finalized_ref(&self, chain: Chain) -> anyhow::Result<BlockRef> {
        self.observed("finalized_head", "single", async {
            let block = self
                .provider
                .get_block_by_number(BlockNumberOrTag::Finalized)
                .await?
                .context("finalized block not found")?;
            Ok(BlockRef {
                chain,
                number: block.header().number,
                hash: block.header().hash,
                parent_hash: block.header().parent_hash,
            })
        })
        .await
        .map_err(source_request_error)
    }

    async fn fetch_block(&self, block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        self.observed("block", "single", async {
            fetch::fetch_block(&self.provider, block_number).await
        })
        .await
        .map_err(source_request_error)
    }

    async fn historical_transaction_blocks(
        &self,
        chain: Chain,
        range: BlockRange,
        targets: &[&parseon_core::Target],
    ) -> anyhow::Result<Option<std::collections::BTreeSet<BlockNumber>>> {
        self.transaction_backfill(chain, range, targets).await
    }

    async fn fetch_complete_receipts(
        &self,
        reference: BlockRef,
        block: &SourceBlock,
    ) -> anyhow::Result<Vec<SourceReceipt>> {
        if block.transaction_count == 0 {
            return Ok(Vec::new());
        }
        if self.block_receipts_capability.load(Ordering::Relaxed) != CAPABILITY_UNSUPPORTED {
            let response = self
                .observed("receipts", "block_receipts", async {
                    Ok(self.provider.get_block_receipts(reference.number.into()).await?)
                })
                .await;
            match response {
                Ok(Some(receipts)) if receipts.len() >= block.transaction_count => {
                    self.block_receipts_capability.store(CAPABILITY_SUPPORTED, Ordering::Relaxed);
                    return receipts
                        .iter()
                        .map(|r| fetch::activity_receipt(r, reference))
                        .collect();
                }
                Ok(_) => {}
                Err(error) if block_receipts_unavailable(&error) => {
                    self.block_receipts_capability.store(CAPABILITY_UNSUPPORTED, Ordering::Relaxed);
                }
                Err(error) => return Err(source_request_error(error)),
            }
        }
        let hashes: Vec<_> = block.transactions.iter().map(|tx| tx.hash).collect();
        if let Some(receipts) = self
            .try_batched_receipts(reference, &hashes, fetch::activity_receipt)
            .await
            .map_err(source_request_error)?
        {
            return Ok(receipts);
        }
        self.single_receipts(reference, &hashes, fetch::activity_receipt)
            .await
            .map_err(source_request_error)
    }

    async fn fetch_execution_outcomes(
        &self,
        block: BlockRef,
        transaction_count: usize,
        transaction_hashes: &[TxHash],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        self.optimized_receipts(block, transaction_count, transaction_hashes)
            .await
            .map_err(source_request_error)
    }

    async fn fetch_logs(&self, query: LogQuery) -> anyhow::Result<Vec<SourceLog>> {
        if query.is_empty() {
            return Ok(Vec::new());
        }
        let range = query.range();
        let Some(&id) = self.chain_id.get().filter(|_| self.is_historical(range)) else {
            return self.rpc_logs(query, None).await;
        };
        let chain = Chain::new(id);
        if query.block().is_none() {
            if let Some(config) = self
                .etherscan
                .as_ref()
                .filter(|config| config.events && config.client.supports(chain))
            {
                let result = self
                    .explorer_range(
                        chain,
                        range,
                        "event",
                        self.explorer_logs(&config.client, chain, &query),
                    )
                    .await?;
                return match result {
                    Some(logs) => Ok(logs),
                    None => self.rpc_logs(query, None).await,
                };
            }
            if let Some(archive) =
                self.archive.as_ref().filter(|archive| archive.dataset(chain).is_some())
            {
                match self.archive_logs(archive.as_ref(), chain, &query).await {
                    Ok(logs) => {
                        self.report_range(chain, range, "event", "sqd-finalized-events+rpc");
                        return Ok(logs);
                    }
                    Err(error) if error.is::<parseon_core::CheckpointMismatch>() => {
                        return Err(error);
                    }
                    Err(_) => {
                        tracing::warn!(
                            chain_id = id,
                            from = range.start(),
                            to = range.end(),
                            "SQD coverage or parity check failed; retrying range on RPC"
                        );
                        self.report_range(chain, range, "event", "json-rpc-fallback");
                        return self.rpc_logs(query, None).await;
                    }
                }
            }
        }
        self.report_range(chain, range, "event", "json-rpc");
        self.rpc_logs(query, None).await
    }

    async fn set_rpc_url(&self, rpc_url: &Url) -> anyhow::Result<()> {
        let transport =
            self.transport.as_ref().context("RPC URL rotation requires a live HTTP transport")?;
        let mut generation = self.generation.write().await;
        *generation = generation.checked_add(1).context("source generation exhausted")?;
        transport.set_url(rpc_url.clone());
        *self.receipt_costs.lock() = ReceiptCosts::default();
        for width in &self.log_widths {
            *width.lock() = LogWidth::default();
        }
        self.observed_head.store(0, Ordering::Relaxed);
        self.batch_capability.store(CAPABILITY_UNKNOWN, Ordering::Relaxed);
        self.block_receipts_capability.store(CAPABILITY_UNKNOWN, Ordering::Relaxed);
        Ok(())
    }
}

fn source_request_error(error: anyhow::Error) -> anyhow::Error {
    if error
        .chain()
        .any(|cause| cause.downcast_ref::<alloy::transports::TransportError>().is_some())
    {
        anyhow::Error::new(BlockSourceRequestError::new(error))
    } else {
        error
    }
}

fn log_range_limited(error: &anyhow::Error) -> bool {
    let Some((_, message, retryable)) = rpc_error_response(error) else { return false };
    let message = message.to_ascii_lowercase();
    if retryable
        && ["rate limit", "rate exceeded", "too many requests", "request limit", "credits"]
            .iter()
            .any(|needle| message.contains(needle))
    {
        return false;
    }
    (message.contains("block")
        && message.contains("range")
        && ["limit", "limited", "exceed", "too wide", "too large"]
            .iter()
            .any(|needle| message.contains(needle)))
        || (message.contains("query returned more than") && message.contains("result"))
        || message.contains("log response size exceeded")
        || (message.contains("too many")
            && (message.contains("logs") || message.contains("results")))
}

fn rpc_error_response(error: &anyhow::Error) -> Option<(i64, &str, bool)> {
    let response = error.downcast_ref::<alloy::transports::TransportError>()?.as_error_resp()?;
    Some((response.code, response.message.as_ref(), response.is_retry_err()))
}

fn block_receipts_unavailable(error: &anyhow::Error) -> bool {
    rpc_error_response(error).is_some_and(|(code, _, _)| matches!(code, -32601 | -32602))
        || error.downcast_ref::<fetch::BlockReceiptsResponseError>().is_some()
}

fn unsupported_batch(error: &anyhow::Error) -> bool {
    rpc_error_response(error).is_some_and(|(code, message, _)| {
        if code == -32600 {
            return true;
        }
        let message = message.to_ascii_lowercase();
        message.contains("batch")
            && ["not supported", "unsupported", "disabled", "not allowed"]
                .iter()
                .any(|needle| message.contains(needle))
    })
}

pub(crate) fn build(
    rpc_url: &Url,
    credit_count_header: Option<alloy::transports::http::reqwest::header::HeaderName>,
    telemetry: Arc<dyn Telemetry>,
) -> anyhow::Result<(HttpProvider, RotatingHttp)> {
    let client = Client::builder()
        .redirect(alloy::transports::http::reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .context("build HTTP client")?;
    let transport = RotatingHttp::new(client, rpc_url.clone(), credit_count_header, telemetry);
    let rpc_client = RpcClient::new(transport.clone(), transport.guess_local());
    Ok((RootProvider::<AnyNetwork>::new(rpc_client), transport))
}

pub(crate) async fn chain_id(provider: &HttpProvider) -> anyhow::Result<u64> {
    Ok(provider.get_chain_id().await?)
}

pub(crate) async fn finalized_number(provider: &HttpProvider) -> anyhow::Result<u64> {
    let block = provider
        .get_block_by_number(BlockNumberOrTag::Finalized)
        .await?
        .context("finalized block not found")?;
    Ok(block.header().number)
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use alloy::network::AnyNetwork;
    use alloy::primitives::{Address, B256, Bytes, U256};
    use alloy::providers::RootProvider;
    use alloy::rpc::client::RpcClient;
    use alloy::transports::mock::Asserter;
    use alloy_json_rpc::ErrorPayload;
    use alloy_rpc_types_any::AnyTransactionReceipt;
    use parseon_core::SourceLog;
    use parseon_core::ports::{BlockRange, BlockSource, LogQuery, LogTarget, NoopTelemetry};

    use super::{
        CAPABILITY_SUPPORTED, CAPABILITY_UNKNOWN, CAPABILITY_UNSUPPORTED, JsonRpcBlockSource,
        RpcConfig, exact_log_filters,
    };
    use crate::fetch;

    fn source(asserter: Asserter) -> JsonRpcBlockSource {
        source_with_batch_size(asserter, 20)
    }

    fn source_with_batch_size(asserter: Asserter, batch_size: usize) -> JsonRpcBlockSource {
        JsonRpcBlockSource::with_provider(
            RootProvider::<AnyNetwork>::new(RpcClient::mocked(asserter)),
            &RpcConfig {
                request_concurrency: NonZeroUsize::new(4).expect("non-zero"),
                batch_size: NonZeroUsize::new(batch_size).expect("non-zero"),
                ..RpcConfig::default()
            },
            Arc::new(NoopTelemetry),
        )
    }

    fn query(start: u64, end: u64) -> LogQuery {
        LogQuery::new(
            BlockRange::new(start, end).expect("ordered range"),
            vec![LogTarget::new(Address::ZERO, B256::ZERO)],
        )
    }

    fn rpc_error(code: i64, message: &'static str) -> ErrorPayload {
        ErrorPayload { code, message: Cow::Borrowed(message), data: None }
    }

    fn receipt(transaction_hash: B256, succeeded: bool) -> AnyTransactionReceipt {
        serde_json::from_value(serde_json::json!({
            "status": if succeeded { "0x1" } else { "0x0" },
            "cumulativeGasUsed": "0x1",
            "logs": [],
            "logsBloom": format!("0x{}", "00".repeat(256)),
            "type": "0x0",
            "transactionHash": format!("{transaction_hash:#x}"),
            "transactionIndex": "0x0",
            "blockHash": format!("{:#x}", B256::repeat_byte(9)),
            "blockNumber": "0xa",
            "gasUsed": "0x1",
            "effectiveGasPrice": "0x1",
            "from": format!("{:#x}", Address::ZERO),
            "to": format!("{:#x}", Address::repeat_byte(1)),
            "contractAddress": null
        }))
        .expect("valid receipt fixture")
    }

    fn block_ref() -> parseon_core::BlockRef {
        parseon_core::BlockRef {
            chain: parseon_core::Chain::new(1),
            number: 10,
            hash: B256::repeat_byte(9),
            parent_hash: B256::repeat_byte(8),
        }
    }

    fn rpc_log(block_number: u64, log_index: u64) -> alloy::rpc::types::Log {
        serde_json::from_value(serde_json::json!({
            "address": format!("{:#x}", Address::ZERO),
            "topics": [format!("{:#x}", B256::ZERO)],
            "data": "0x",
            "blockHash": format!("{:#x}", B256::repeat_byte(9)),
            "blockNumber": format!("0x{block_number:x}"),
            "transactionHash": format!("{:#x}", B256::repeat_byte(block_number.to_le_bytes()[0])),
            "transactionIndex": "0x0",
            "logIndex": format!("0x{log_index:x}"),
            "removed": false
        }))
        .expect("valid log fixture")
    }

    struct ShortArchive;

    #[async_trait::async_trait]
    impl parseon_core::ports::source::HistoricalLogSource for ShortArchive {
        fn dataset(&self, _: parseon_core::Chain) -> Option<&'static str> {
            Some("fixture")
        }
        async fn read_page(
            &self,
            chain: parseon_core::Chain,
            query: &LogQuery,
        ) -> anyhow::Result<parseon_core::ports::source::HistoricalLogPage> {
            let number = query.range().start();
            let header = parseon_core::BlockRef {
                chain,
                number,
                hash: B256::with_last_byte(u8::try_from(number)?),
                parent_hash: B256::with_last_byte(u8::try_from(number - 1)?),
            };
            Ok(parseon_core::ports::source::HistoricalLogPage {
                source: "fixture",
                first: header,
                last: header,
                logs: Vec::new(),
            })
        }
    }

    fn header(number: u8, hash: u8) -> alloy::rpc::types::Block {
        let mut block: alloy::rpc::types::Block = alloy::rpc::types::Block::default();
        block.header.number = u64::from(number);
        block.header.hash = B256::with_last_byte(hash);
        block.header.parent_hash = B256::with_last_byte(number - 1);
        block
    }

    #[tokio::test]
    async fn rejects_forked_or_misplaced_historical_candidates() {
        let asserter = Asserter::new();
        let source = source(asserter.clone());
        let mut block = header(10, 10);
        let hash = B256::repeat_byte(1);
        block.transactions = alloy::network::primitives::BlockTransactions::Hashes(vec![hash]);
        let expected = Some(block.header.hash);
        for (block_hash, index, valid) in [
            (expected, Some(0), true),
            (None, None, true),
            (expected, Some(1), false),
            (Some(B256::ZERO), Some(0), false),
        ] {
            asserter.push_success(&block);
            let row = crate::etherscan::Candidate { number: 10, hash, index, block_hash };
            assert_eq!(source.verify_candidates(10, vec![row]).await.is_ok(), valid);
        }
    }

    #[test]
    fn historical_plans_only_use_eligible_explorer_chains_and_targets() {
        use parseon_core::ports::BlockSourceFactory;
        use parseon_core::{Chain, Target};
        let client = crate::Etherscan::new(
            "https://api.etherscan.io/v2/api".parse().unwrap(),
            "fixture".into(),
            vec![1],
            3,
            100,
            1000,
        )
        .unwrap();
        let factory = super::JsonRpcBlockSourceFactory::new(
            RpcConfig {
                etherscan: Some(crate::EtherscanConfig {
                    client: Arc::new(client),
                    events: false,
                    calls: false,
                    activity: true,
                }),
                ..RpcConfig::default()
            },
            Arc::new(NoopTelemetry),
        );
        let account = Target::AddressActivity(Address::ZERO);
        let event = Target::Event(parseon_core::EventTarget {
            address: Address::ZERO,
            topic0: B256::ZERO,
            params: Vec::new(),
        });
        let plan = |id, target, head| factory.historical_source(Chain::new(id), target, 1, head);
        assert_eq!(plan(1, &account, 1_000), "etherscan-v2+rpc");
        assert_eq!(plan(1, &account, 128), "json-rpc");
        assert_eq!(plan(8453, &account, 1_000), "json-rpc");
        assert_eq!(plan(1, &event, 1_000), "json-rpc");
    }

    #[tokio::test]
    async fn archive_manifest_probe_records_the_actual_source_and_dataset() {
        let asserter = Asserter::new();
        let mut source = source(asserter.clone());
        source.archive = Some(Arc::new(ShortArchive));
        let target = LogTarget::new(Address::ZERO, B256::ZERO);
        let mut block = block_ref();
        block.hash = B256::with_last_byte(10);
        block.parent_hash = B256::with_last_byte(9);
        for (hash, strategy) in
            [(block.hash, "sqd-finalized-events+rpc"), (B256::ZERO, "json-rpc-fallback")]
        {
            block.hash = hash;
            asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
            assert_eq!(
                source.probe_event_history(block, target, Some("fixture")).await.unwrap(),
                strategy
            );
        }
    }

    #[tokio::test]
    async fn verifies_partial_archive_pages_then_falls_back_from_the_start_on_disagreement() {
        let asserter = Asserter::new();
        let mut source = source(asserter.clone());
        source.archive = Some(Arc::new(ShortArchive));
        source.chain_id.set(1).unwrap();
        source.observed_head.store(1_000, Ordering::Relaxed);
        for number in [10, 11] {
            asserter.push_success(&header(number, number));
            asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        }
        assert_eq!(source.fetch_logs(query(10, 11)).await.unwrap(), Vec::<SourceLog>::new());
        assert!(asserter.read_q().is_empty());
        asserter.push_success(&header(10, 10));
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        asserter.push_success(&header(11, 99));
        asserter.push_failure_msg("RPC fallback fixture");
        assert!(source.fetch_logs(query(10, 11)).await.is_err());
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn fetches_a_supported_log_range_once() {
        let asserter = Asserter::new();
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());

        assert_eq!(
            source(asserter.clone()).adaptive_logs(query(10, 12)).await.unwrap(),
            Vec::<SourceLog>::new()
        );
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn bisects_provider_log_range_limits() {
        let asserter = Asserter::new();
        asserter.push_failure_msg("block range exceeds provider limit");
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());

        assert_eq!(
            source(asserter.clone()).adaptive_logs(query(10, 11)).await.unwrap(),
            Vec::<SourceLog>::new()
        );
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn bisects_plural_provider_block_range_limits() {
        let asserter = Asserter::new();
        asserter.push_failure(rpc_error(
            -32602,
            "eth_getLogs and eth_newFilter are limited to a 10,000 blocks range",
        ));
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());

        assert_eq!(
            source(asserter.clone()).adaptive_logs(query(10, 11)).await.unwrap(),
            Vec::<SourceLog>::new()
        );
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn sorts_logs_after_ranged_fetching() {
        let asserter = Asserter::new();
        asserter.push_success(&vec![rpc_log(12, 3), rpc_log(10, 2), rpc_log(10, 1)]);

        let logs = source(asserter).adaptive_logs(query(10, 12)).await.unwrap();

        assert_eq!(
            logs.iter().map(|log| (log.block_number, log.log_index)).collect::<Vec<_>>(),
            [(Some(10), Some(1)), (Some(10), Some(2)), (Some(12), Some(3))]
        );
    }

    #[tokio::test]
    async fn does_not_split_unrelated_rpc_failures() {
        let asserter = Asserter::new();
        asserter.push_failure_msg("rate limit exceeded");
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());

        assert!(source(asserter.clone()).adaptive_logs(query(10, 11)).await.is_err());
        assert_eq!(asserter.read_q().len(), 1);
    }

    #[tokio::test]
    async fn does_not_split_rpc_rate_limits() {
        let asserter = Asserter::new();
        asserter.push_failure(rpc_error(-32005, "rate limited, try again later"));
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());

        assert!(source(asserter.clone()).adaptive_logs(query(10, 11)).await.is_err());
        assert_eq!(asserter.read_q().len(), 1);
    }

    #[tokio::test]
    async fn fails_when_one_block_exceeds_the_log_limit() {
        let asserter = Asserter::new();
        asserter.push_failure_msg("too many log results");

        let error = source(asserter).adaptive_logs(query(10, 10)).await.unwrap_err();
        assert!(error.to_string().contains("single block 10"));
    }

    #[tokio::test]
    async fn remembers_log_width_for_subsequent_filtered_queries() {
        let asserter = Asserter::new();
        asserter.push_failure_msg("block range exceeds provider limit");
        for _ in 0..4 {
            asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        }
        let source = source(asserter.clone());
        source.adaptive_logs(query(10, 13)).await.unwrap();
        source.adaptive_logs(query(20, 23)).await.unwrap();
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn partitions_dense_singletons_by_target_before_receipt_fallback() {
        let asserter = Asserter::new();
        asserter.push_failure_msg("too many log results");
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        asserter.push_success(&Vec::<alloy::rpc::types::Log>::new());
        let targets = vec![
            LogTarget::new(Address::ZERO, B256::ZERO),
            LogTarget::new(Address::repeat_byte(1), B256::ZERO),
        ];
        let source = source(asserter.clone());
        assert_eq!(
            source.adaptive_logs(LogQuery::new(BlockRange::single(10), targets)).await.unwrap(),
            Vec::<SourceLog>::new()
        );
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn confirms_pinned_header_before_classifying_inconsistent_log_metadata() {
        let pinned = block_ref();
        for conflicting_header in [true, false] {
            let asserter = Asserter::new();
            let log = rpc_log(10, 0);
            let mut observed = header(10, 3);
            if !conflicting_header {
                observed.header.hash = pinned.hash;
                observed.header.parent_hash = pinned.parent_hash;
            }
            asserter.push_success(&vec![log]);
            asserter.push_success(&observed);
            let query = LogQuery::at_block(pinned, vec![LogTarget::new(Address::ZERO, B256::ZERO)]);
            let error = source(asserter).fetch_logs(query).await.unwrap_err();
            assert_eq!(error.is::<parseon_core::CheckpointMismatch>(), conflicting_header);
        }
    }

    #[tokio::test]
    async fn rejects_forked_empty_receipt_fallback_for_hash_pinned_queries() {
        let pinned = block_ref();
        let query = LogQuery::at_block(pinned, vec![LogTarget::new(Address::ZERO, B256::ZERO)]);
        for agrees in [false, true] {
            let asserter = Asserter::new();
            let mut observed = header(10, 7);
            if agrees {
                observed.header.hash = pinned.hash;
                observed.header.parent_hash = pinned.parent_hash;
            }
            asserter.push_failure_msg("unknown field blockHash");
            asserter.push_success(&observed);
            if agrees {
                asserter.push_success(&Vec::<AnyTransactionReceipt>::new());
            }
            let result = source(asserter.clone()).fetch_logs(query.clone()).await;
            if agrees {
                assert_eq!(result.unwrap(), Vec::<SourceLog>::new());
            } else {
                let conflict =
                    result.unwrap_err().downcast::<parseon_core::CheckpointMismatch>().unwrap();
                assert_eq!(
                    (conflict.expected, conflict.observed),
                    (pinned.hash, observed.header.hash)
                );
            }
            assert!(asserter.read_q().is_empty());
        }
    }

    #[tokio::test]
    async fn recovers_dense_singletons_only_with_a_complete_matching_receipt_set() {
        let hash = B256::repeat_byte(10);
        let mut block = header(10, 9);
        block.header.hash = B256::repeat_byte(9);
        block.transactions = alloy::network::primitives::BlockTransactions::Hashes(vec![hash]);
        let mut raw = serde_json::to_value(receipt(hash, true)).unwrap();
        raw["logs"] = serde_json::json!([rpc_log(10, 0)]);
        let valid: AnyTransactionReceipt = serde_json::from_value(raw.clone()).unwrap();
        let asserter = Asserter::new();
        asserter.push_failure_msg("too many log results");
        asserter.push_success(&block);
        asserter.push_success(&vec![valid]);
        let logs = source(asserter).adaptive_logs(query(10, 10)).await.unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].transaction_hash, Some(hash));

        raw["logs"][0]["logIndex"] = serde_json::json!("0x2");
        let bad: AnyTransactionReceipt = serde_json::from_value(raw).unwrap();
        for incomplete in [vec![], vec![bad]] {
            let asserter = Asserter::new();
            asserter.push_failure_msg("too many log results");
            asserter.push_success(&block);
            asserter.push_success(&incomplete);
            assert!(source(asserter).adaptive_logs(query(10, 10)).await.is_err());
        }
    }

    #[test]
    fn exact_log_filters_never_create_cross_product_targets() {
        let first_address = Address::repeat_byte(1);
        let second_address = Address::repeat_byte(2);
        let first_topic = B256::repeat_byte(3);
        let second_topic = B256::repeat_byte(4);

        let filters = exact_log_filters(&[
            LogTarget::new(first_address, first_topic),
            LogTarget::new(second_address, second_topic),
        ]);

        assert_eq!(filters.len(), 2);
        assert!(filters.iter().any(|filter| filter.address.matches(&first_address)
            && filter.topics[0].matches(&first_topic)));
        assert!(!filters.iter().any(|filter| {
            filter.address.matches(&first_address) && filter.topics[0].matches(&second_topic)
        }));
    }

    #[tokio::test]
    async fn physical_transaction_count_includes_creations_and_original_indexes() {
        let asserter = Asserter::new();
        let mut header = serde_json::to_value(header(10, 10)).unwrap();
        let transaction = |index: u8, to: Option<Address>| {
            serde_json::json!({
                "hash": B256::repeat_byte(index), "blockHash": header["hash"], "blockNumber": "0xa",
                "transactionIndex": format!("0x{index:x}"), "type": "0x0", "to": to,
                "from": Address::ZERO, "input": "0x", "nonce": "0x0", "value": "0x0",
                "gas": "0x5208", "gasPrice": "0x1", "v": "0x1b", "r": "0x1", "s": "0x1"
            })
        };
        header["transactions"] = serde_json::json!([
            transaction(0, None),
            transaction(1, Some(Address::ZERO)),
            transaction(2, None)
        ]);
        asserter.push_success(&header);
        let full = source(asserter).fetch_block(10).await.unwrap();
        assert_eq!(full.transaction_count, 3);
        assert_eq!(
            full.transactions.iter().map(|tx| (tx.transaction_index, tx.to)).collect::<Vec<_>>(),
            [(0, None), (1, Some(Address::ZERO)), (2, None)]
        );
    }

    #[tokio::test]
    async fn block_receipts_are_reordered_to_match_requested_hashes() {
        let asserter = Asserter::new();
        let first = B256::repeat_byte(1);
        let second = B256::repeat_byte(2);
        let mut second_row = serde_json::to_value(receipt(second, false)).unwrap();
        second_row["transactionIndex"] = serde_json::json!("0x1");
        asserter
            .push_success(&vec![second_row, serde_json::to_value(receipt(first, true)).unwrap()]);
        let source = source(asserter);

        let outcomes =
            fetch::fetch_block_receipts(&source.provider, block_ref(), 2, &[first, second])
                .await
                .unwrap();

        assert_eq!(outcomes[0].transaction_hash, first);
        assert!(outcomes[0].succeeded);
        assert_eq!(outcomes[1].transaction_hash, second);
        assert!(!outcomes[1].succeeded);
    }

    #[tokio::test]
    async fn wrong_branch_receipts_fail_on_every_strategy() {
        let hashes = [B256::repeat_byte(1), B256::repeat_byte(2)];
        let wrong_block = parseon_core::BlockRef { hash: B256::repeat_byte(7), ..block_ref() };
        for size in 1..=3 {
            let asserter = Asserter::new();
            if size == 3 {
                asserter.push_success(&vec![receipt(hashes[0], true), receipt(hashes[1], true)]);
            } else {
                for hash in &hashes[..size] {
                    asserter.push_success(&receipt(*hash, true));
                }
            }
            let source = source_with_batch_size(asserter, if size == 3 { 1 } else { 2 });
            let requested = &hashes[..size.min(hashes.len())];
            let error = source
                .optimized_receipts(wrong_block, requested.len(), requested)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("expected block"), "{error:#}");
        }
    }

    #[tokio::test]
    async fn rotation_waits_until_pinned_work_can_no_longer_publish() {
        let source = JsonRpcBlockSource::connect(
            &"http://localhost:8545".parse().unwrap(),
            &RpcConfig::default(),
            Arc::new(NoopTelemetry),
        )
        .unwrap();
        let lease = source.pin_generation().await;
        let url = "http://localhost:9545".parse().unwrap();
        let pending = source.set_rpc_url(&url);
        tokio::pin!(pending);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut pending).await.is_err()
        );
        drop(lease);
        pending.await.unwrap();
    }

    #[tokio::test]
    async fn receipt_batches_preserve_order_across_concurrent_chunks() {
        let asserter = Asserter::new();
        let hashes = (1..=5).map(B256::repeat_byte).collect::<Vec<_>>();
        for hash in &hashes {
            asserter.push_success(&receipt(*hash, true));
        }
        let source = source_with_batch_size(asserter, 2);

        let outcomes =
            source.batched_receipts(block_ref(), &hashes, fetch::receipt_outcome).await.unwrap();

        assert_eq!(
            outcomes.iter().map(|outcome| outcome.transaction_hash).collect::<Vec<_>>(),
            hashes
        );
    }

    fn activity_block(hashes: &[B256]) -> parseon_core::SourceBlock {
        let block = block_ref();
        parseon_core::SourceBlock {
            timestamp: 0,
            transaction_count: hashes.len(),
            hash: block.hash,
            parent_hash: block.parent_hash,
            number: block.number,
            transactions: hashes
                .iter()
                .enumerate()
                .map(|(index, &hash)| parseon_core::BlockTransaction {
                    transaction_index: u64::try_from(index).unwrap(),
                    hash,
                    from: Address::ZERO,
                    to: Some(Address::repeat_byte(1)),
                    value: U256::ZERO,
                    input: Bytes::new(),
                })
                .collect(),
        }
    }

    #[tokio::test]
    async fn incomplete_block_receipts_use_bounded_batches_for_address_activity() {
        let asserter = Asserter::new();
        let hashes = [B256::repeat_byte(10), B256::repeat_byte(2), B256::repeat_byte(3)];
        asserter.push_success(&vec![receipt(hashes[0], true)]);
        for (index, &hash) in hashes.iter().enumerate() {
            let mut row = serde_json::to_value(receipt(hash, index == 0)).unwrap();
            row["transactionIndex"] = serde_json::json!(format!("0x{index:x}"));
            if index == 0 {
                row["logs"] = serde_json::json!([rpc_log(10, 0)]);
            }
            asserter.push_success(&row);
        }
        let source = source_with_batch_size(asserter.clone(), 2);

        let receipts =
            source.fetch_complete_receipts(block_ref(), &activity_block(&hashes)).await.unwrap();

        assert_eq!(
            receipts.iter().map(|receipt| receipt.outcome.transaction_hash).collect::<Vec<_>>(),
            hashes
        );
        assert_eq!(receipts[0].logs.len(), 1);
        assert!(receipts[0].outcome.succeeded);
        assert!(!receipts[1].outcome.succeeded);
        assert_eq!(source.batch_capability.load(Ordering::Relaxed), CAPABILITY_SUPPORTED);
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn missing_activity_receipt_does_not_fan_out_to_single_retries() {
        let asserter = Asserter::new();
        let hashes = [B256::repeat_byte(1), B256::repeat_byte(2)];
        asserter.push_failure(ErrorPayload::method_not_found());
        asserter.push_success(&receipt(hashes[0], true));
        asserter.push_success(&Option::<AnyTransactionReceipt>::None);
        asserter.push_success(&receipt(hashes[0], true));
        let source = source_with_batch_size(asserter.clone(), 2);

        let error = source
            .fetch_complete_receipts(block_ref(), &activity_block(&hashes))
            .await
            .unwrap_err();

        assert!(error.to_string().contains("not found"));
        assert_eq!(source.batch_capability.load(Ordering::Relaxed), CAPABILITY_UNKNOWN);
        assert_eq!(asserter.read_q().len(), 1);
    }

    #[tokio::test]
    async fn chooses_batches_for_sparse_blocks_and_whole_receipts_for_dense_blocks() {
        let asserter = Asserter::new();
        let source = source_with_batch_size(asserter.clone(), 2);
        let hashes = [B256::repeat_byte(1), B256::repeat_byte(2), B256::repeat_byte(3)];
        let receipts: Vec<_> = hashes
            .iter()
            .enumerate()
            .map(|(index, hash)| {
                let mut receipt = serde_json::to_value(receipt(*hash, true)).unwrap();
                receipt["transactionIndex"] = serde_json::json!(format!("0x{index:x}"));
                receipt
            })
            .collect();
        for row in &receipts {
            asserter.push_success(row);
        }
        source.optimized_receipts(block_ref(), 100, &hashes).await.unwrap();
        assert_eq!(source.batch_capability.load(Ordering::Relaxed), CAPABILITY_SUPPORTED);
        assert_eq!(source.block_receipts_capability.load(Ordering::Relaxed), CAPABILITY_UNKNOWN);
        asserter.push_success(&receipts);
        source.optimized_receipts(block_ref(), 3, &hashes).await.unwrap();
        assert_eq!(source.block_receipts_capability.load(Ordering::Relaxed), CAPABILITY_SUPPORTED);
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn missing_block_receipts_method_falls_back_and_caches_capability() {
        let asserter = Asserter::new();
        let hashes = (1..=3).map(B256::repeat_byte).collect::<Vec<_>>();
        asserter.push_failure(ErrorPayload::method_not_found());
        for hash in &hashes {
            asserter.push_success(&receipt(*hash, true));
        }
        let source = source_with_batch_size(asserter.clone(), 2);

        let outcomes = source.optimized_receipts(block_ref(), hashes.len(), &hashes).await.unwrap();

        assert_eq!(outcomes.len(), hashes.len());
        assert_eq!(
            source.block_receipts_capability.load(Ordering::Relaxed),
            CAPABILITY_UNSUPPORTED
        );
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn unsupported_batches_fall_back_to_ordered_single_receipts() {
        let asserter = Asserter::new();
        let hashes = [B256::repeat_byte(1), B256::repeat_byte(2)];
        asserter.push_failure(ErrorPayload::invalid_request());
        asserter.push_failure(ErrorPayload::invalid_request());
        for hash in hashes {
            asserter.push_success(&receipt(hash, true));
        }
        let source = source_with_batch_size(asserter.clone(), 2);

        let outcomes = source.optimized_receipts(block_ref(), hashes.len(), &hashes).await.unwrap();

        assert_eq!(
            outcomes.iter().map(|outcome| outcome.transaction_hash).collect::<Vec<_>>(),
            hashes
        );
        assert_eq!(source.batch_capability.load(Ordering::Relaxed), CAPABILITY_UNSUPPORTED);
        assert!(asserter.read_q().is_empty());
    }

    #[tokio::test]
    async fn transient_block_receipt_failures_do_not_fan_out() {
        let asserter = Asserter::new();
        let hashes = (1..=3).map(B256::repeat_byte).collect::<Vec<_>>();
        asserter.push_failure(rpc_error(-32005, "rate limited"));
        asserter.push_success(&receipt(hashes[0], true));
        let source = source_with_batch_size(asserter.clone(), 2);

        assert!(source.optimized_receipts(block_ref(), hashes.len(), &hashes).await.is_err());
        assert_eq!(asserter.read_q().len(), 1);
    }

    #[tokio::test]
    async fn set_rpc_url_rotates_the_transport_and_resets_endpoint_capabilities() {
        let source = JsonRpcBlockSource::connect(
            &"http://localhost:8545".parse().unwrap(),
            &RpcConfig::default(),
            Arc::new(NoopTelemetry),
        )
        .unwrap();
        source.batch_capability.store(CAPABILITY_SUPPORTED, Ordering::Relaxed);
        source.block_receipts_capability.store(CAPABILITY_SUPPORTED, Ordering::Relaxed);

        BlockSource::set_rpc_url(&source, &"http://localhost:9545".parse().unwrap()).await.unwrap();

        assert_eq!(source.batch_capability.load(Ordering::Relaxed), CAPABILITY_UNKNOWN);
        assert_eq!(source.block_receipts_capability.load(Ordering::Relaxed), CAPABILITY_UNKNOWN);
    }

    #[tokio::test]
    async fn set_rpc_url_bails_for_mocked_transports() {
        let source = source(Asserter::new());

        assert!(
            BlockSource::set_rpc_url(&source, &"http://localhost:9545".parse().unwrap())
                .await
                .is_err()
        );
    }

    #[test]
    fn redacts_transport_errors_but_preserves_safe_response_errors() {
        let transport = anyhow::Error::new(alloy::transports::TransportErrorKind::custom_str(
            "https://secret.invalid failed",
        ));
        let transport = super::source_request_error(transport);
        assert!(transport.downcast_ref::<parseon_core::ports::BlockSourceRequestError>().is_some());

        let response = anyhow::Error::new(fetch::BlockReceiptsResponseError::MissingBlock(10));
        let response = super::source_request_error(response);
        assert!(response.downcast_ref::<fetch::BlockReceiptsResponseError>().is_some());
    }
}

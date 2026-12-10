use std::collections::HashMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Semaphore;

use crate::commands::ResultQuery;
use crate::monitor::Monitor;
use crate::ports::{
    BlockCache, BlockCacheFactory, BlockCommit, BlockSource, BlockSourceFactory, ChainRecord,
    ChainRepository, ChainUpdate, IndexStorage, MonitorRecord, MonitorRepository, NewChain,
    NewMonitor, NoopSink, NoopTelemetry, RegisteredChain, ResultRecord, ResultRepository,
};
use crate::status::RuntimeStatus;
use crate::supervisor::{Supervisor, SupervisorConfig, SupervisorDependencies, SupervisorHandle};
use crate::{BlockNumber, Chain, ChainId, ExecutionOutcome, MonitorId, SourceBlock, TxHash, Url};

pub(crate) fn url(value: &str) -> Url {
    Url::parse(value).expect("test URL parses")
}

pub(crate) async fn wait_for(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("condition met within timeout");
}

pub(crate) struct TestSource {
    port: std::sync::atomic::AtomicU16,
    history: Arc<Mutex<HashMap<(u16, BlockNumber), crate::B256>>>,
    chain_id: u64,
    stalled_probe: Option<Arc<OperationPause>>,
    finalized_head: Arc<std::sync::atomic::AtomicU64>,
    fail_probe: Arc<AtomicBool>,
    rotation_supported: bool,
    rotations: Arc<Mutex<Vec<Url>>>,
}

#[async_trait]
impl BlockSource for TestSource {
    async fn block_ref(
        &self,
        chain: Chain,
        number: BlockNumber,
    ) -> anyhow::Result<crate::BlockRef> {
        Ok(crate::BlockRef {
            chain,
            number,
            hash: self
                .history
                .lock()
                .get(&(self.port.load(Ordering::Relaxed), number))
                .copied()
                .unwrap_or_default(),
            parent_hash: crate::B256::ZERO,
        })
    }

    async fn chain_id(&self) -> anyhow::Result<u64> {
        if let Some(gate) = &self.stalled_probe {
            gate.pause().await;
        }
        anyhow::ensure!(!self.fail_probe.load(Ordering::Relaxed), "probe failure");
        Ok(self.chain_id)
    }

    async fn finalized_head(&self) -> anyhow::Result<BlockNumber> {
        anyhow::ensure!(!self.fail_probe.load(Ordering::Relaxed), "probe failure");
        Ok(self.finalized_head.load(Ordering::Relaxed))
    }

    async fn fetch_block(&self, _block_number: BlockNumber) -> anyhow::Result<SourceBlock> {
        anyhow::bail!("unused in tests")
    }

    async fn fetch_execution_outcomes(
        &self,
        _block: crate::BlockRef,
        _transaction_count: usize,
        _transaction_hashes: &[TxHash],
    ) -> anyhow::Result<Vec<ExecutionOutcome>> {
        anyhow::bail!("unused in tests")
    }

    async fn set_rpc_url(&self, rpc_url: &Url) -> anyhow::Result<()> {
        anyhow::ensure!(self.rotation_supported, "rotation unsupported");
        self.port.store(rpc_url.port_or_known_default().unwrap_or_default(), Ordering::Relaxed);
        self.rotations.lock().push(rpc_url.clone());
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct TestSourceFactory {
    pub(crate) history: Arc<Mutex<HashMap<(u16, BlockNumber), crate::B256>>>,
    chain_id: u64,
    stalled_port: Option<(u16, Arc<OperationPause>)>,
    finalized_head: Arc<std::sync::atomic::AtomicU64>,
    fail_probe: Arc<AtomicBool>,
    rotation_supported: bool,
    rotations: Arc<Mutex<Vec<Url>>>,
}

impl TestSourceFactory {
    pub(crate) fn rotations(&self) -> Vec<Url> {
        self.rotations.lock().clone()
    }
}

impl BlockSourceFactory for TestSourceFactory {
    fn connect(&self, rpc_url: &Url) -> anyhow::Result<Arc<dyn BlockSource>> {
        let stalled_probe = self
            .stalled_port
            .as_ref()
            .filter(|(port, _)| rpc_url.port() == Some(*port))
            .map(|(_, gate)| gate.clone());
        Ok(Arc::new(TestSource {
            port: std::sync::atomic::AtomicU16::new(
                rpc_url.port_or_known_default().unwrap_or_default(),
            ),
            history: self.history.clone(),
            stalled_probe,
            chain_id: self.chain_id,
            finalized_head: self.finalized_head.clone(),
            fail_probe: self.fail_probe.clone(),
            rotation_supported: self.rotation_supported,
            rotations: self.rotations.clone(),
        }))
    }
}

#[derive(Default)]
pub(crate) struct TestStorage {
    pub(crate) boundary: Mutex<Option<crate::BlockRef>>,
    chains: Mutex<HashMap<ChainId, ChainRecord>>,
    deleted: Mutex<Vec<ChainId>>,
    pub(crate) fail_next_delete: AtomicBool,
    next_update_pause: Mutex<Option<Arc<OperationPause>>>,
    load_monitor_calls: AtomicUsize,
}

pub(crate) struct OperationPause {
    reached: Semaphore,
    resume: Semaphore,
}

impl OperationPause {
    async fn pause(&self) {
        self.reached.add_permits(1);
        self.resume.acquire().await.expect("pause remains open").forget();
    }

    pub(crate) async fn wait_until_reached(&self) {
        self.reached.acquire().await.expect("pause remains open").forget();
    }

    pub(crate) fn resume(&self) {
        self.resume.add_permits(1);
    }
}

impl TestStorage {
    pub(crate) fn deleted_chains(&self) -> Vec<ChainId> {
        self.deleted.lock().clone()
    }

    pub(crate) fn load_monitor_calls(&self) -> usize {
        self.load_monitor_calls.load(Ordering::Relaxed)
    }

    pub(crate) fn pause_next_update(&self) -> Arc<OperationPause> {
        let pause =
            Arc::new(OperationPause { reached: Semaphore::new(0), resume: Semaphore::new(0) });
        *self.next_update_pause.lock() = Some(pause.clone());
        pause
    }
}

#[async_trait]
impl IndexStorage for TestStorage {
    async fn published_boundary(&self, chain: Chain) -> anyhow::Result<Option<crate::BlockRef>> {
        Ok(self.boundary.lock().filter(|row| row.chain == chain))
    }
    async fn acquire_writer(
        &self,
        _: Chain,
        _: &str,
        _: Option<&crate::Url>,
    ) -> anyhow::Result<Option<i64>> {
        Ok(Some(1))
    }

    async fn release_writer(&self, _: Chain, _: &str) -> anyhow::Result<()> {
        Ok(())
    }

    async fn load_monitors(&self, _chain: Chain) -> anyhow::Result<Vec<Monitor>> {
        self.load_monitor_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    async fn commit_block(&self, _commit: &BlockCommit) -> anyhow::Result<()> {
        anyhow::bail!("unused in tests")
    }
}

#[async_trait]
impl ChainRepository for TestStorage {
    async fn suspend_chain(
        &self,
        conflict: crate::CheckpointMismatch,
        _fence: crate::ports::SuspensionFence<'_>,
    ) -> anyhow::Result<bool> {
        let mut chains = self.chains.lock();
        let Some(record) = chains.get_mut(&conflict.chain.id) else { return Ok(false) };
        record.last_conflict = Some(conflict);
        record.suspended = true;
        record.enabled = false;
        Ok(true)
    }

    async fn check_ready(&self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn list_registered_chains(&self) -> anyhow::Result<Vec<RegisteredChain>> {
        Ok(self
            .chains
            .lock()
            .values()
            .map(|record| RegisteredChain {
                suspended: record.suspended,
                last_conflict: record.last_conflict,
                anchor: record.anchor,
                chain: record.chain,
                rpc_url: record.rpc_url.clone(),
                enabled: record.enabled,
            })
            .collect())
    }

    async fn create_chain(&self, chain: NewChain) -> anyhow::Result<ChainRecord> {
        let record = ChainRecord {
            suspended: false,
            last_conflict: None,
            anchor: Some(chain.anchor),
            chain: chain.chain,
            rpc_url: chain.rpc_url,
            enabled: chain.enabled,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };
        self.chains.lock().insert(chain.chain.id, record.clone());
        Ok(record)
    }

    async fn list_chains(&self) -> anyhow::Result<Vec<ChainRecord>> {
        Ok(self.chains.lock().values().cloned().collect())
    }

    async fn get_chain(&self, chain: Chain) -> anyhow::Result<ChainRecord> {
        self.chains.lock().get(&chain.id).cloned().context("unknown chain")
    }

    async fn update_chain(&self, chain: Chain, update: ChainUpdate) -> anyhow::Result<ChainRecord> {
        let record = {
            let mut chains = self.chains.lock();
            let record = chains.get_mut(&chain.id).context("unknown chain")?;
            record.anchor = record.anchor.or(update.anchor);
            if let Some(rpc_url) = update.rpc_url {
                record.rpc_url = rpc_url;
            }
            if let Some(enabled) = update.enabled {
                record.enabled = enabled;
                if enabled {
                    record.suspended = false;
                }
            }
            record.updated_at = chrono::Utc::now();
            record.clone()
        };
        let pause = self.next_update_pause.lock().take();
        if let Some(pause) = pause {
            pause.pause().await;
        }
        Ok(record)
    }

    async fn delete_chain(&self, chain: Chain) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.fail_next_delete.swap(false, Ordering::Relaxed),
            "test deletion failed"
        );
        self.chains.lock().remove(&chain.id);
        self.deleted.lock().push(chain.id);
        Ok(())
    }
}

#[async_trait]
impl MonitorRepository for TestStorage {
    async fn deletion_impact(
        &self,
        _target: crate::ports::DeletionTarget,
    ) -> anyhow::Result<crate::ports::DeletionImpact> {
        anyhow::bail!("unexpected deletion impact request")
    }

    async fn coverage(
        &self,
        _: MonitorId,
        _: Option<u64>,
        _: u16,
    ) -> anyhow::Result<Vec<crate::ports::storage::CoverageSpan>> {
        Ok(Vec::new())
    }
    async fn published_revision(&self, _: MonitorId) -> anyhow::Result<Option<MonitorId>> {
        Ok(None)
    }
    async fn promote_rebuild(
        &self,
        _: MonitorId,
        _: &MonitorRecord,
        _: &MonitorRecord,
    ) -> anyhow::Result<()> {
        anyhow::bail!("unused in tests")
    }

    async fn rejections(
        &self,
        _: MonitorId,
        _: Option<[u8; 25]>,
        _: u16,
    ) -> anyhow::Result<Vec<crate::exception::FilterRejection>> {
        Ok(Vec::new())
    }

    async fn exceptions(
        &self,
        _: MonitorId,
        _: &str,
        _: u16,
    ) -> anyhow::Result<(u64, Vec<crate::exception::DecodeException>)> {
        Ok((0, Vec::new()))
    }

    async fn get_manifest(&self, _name: &str) -> anyhow::Result<Option<MonitorRecord>> {
        Ok(None)
    }
    async fn count_monitors(&self) -> anyhow::Result<usize> {
        anyhow::bail!("unused in tests")
    }

    async fn create_monitor(&self, _monitor: NewMonitor) -> anyhow::Result<MonitorRecord> {
        anyhow::bail!("unused in tests")
    }

    async fn list_monitors(&self, _chain: Option<Chain>) -> anyhow::Result<Vec<MonitorRecord>> {
        anyhow::bail!("unused in tests")
    }

    async fn get_monitor(&self, _id: MonitorId) -> anyhow::Result<MonitorRecord> {
        anyhow::bail!("unused in tests")
    }

    async fn set_monitor_enabled(
        &self,
        _id: MonitorId,
        _enabled: bool,
    ) -> anyhow::Result<MonitorRecord> {
        anyhow::bail!("unused in tests")
    }

    async fn delete_monitor(&self, _id: MonitorId) -> anyhow::Result<()> {
        anyhow::bail!("unused in tests")
    }
}

#[async_trait]
impl ResultRepository for TestStorage {
    async fn result_token_key(&self) -> anyhow::Result<Vec<u8>> {
        Ok(vec![0; 32])
    }
    async fn query_results(
        &self,
        _monitor: &MonitorRecord,
        _query: ResultQuery,
    ) -> anyhow::Result<Vec<ResultRecord>> {
        anyhow::bail!("unused in tests")
    }
}

struct TestCache;

impl BlockCache for TestCache {
    fn get(&self, _block: crate::BlockRef) -> Option<Arc<SourceBlock>> {
        None
    }

    fn put(&self, _chain: Chain, _block: Arc<SourceBlock>) {}

    fn evict_before(&self, _chain: Chain, _block_number: BlockNumber) {}
}

struct TestCacheFactory;

impl BlockCacheFactory for TestCacheFactory {
    fn create(&self) -> Arc<dyn BlockCache> {
        Arc::new(TestCache)
    }
}

pub(crate) struct TestContext {
    pub(crate) storage: Arc<TestStorage>,
    pub(crate) sources: TestSourceFactory,
    pub(crate) statuses: RuntimeStatus,
}

impl TestContext {
    pub(crate) fn new() -> Self {
        Self {
            storage: Arc::new(TestStorage::default()),
            sources: TestSourceFactory {
                history: Arc::default(),
                stalled_port: None,
                chain_id: 1,
                finalized_head: Arc::new(100.into()),
                fail_probe: Arc::new(AtomicBool::new(false)),
                rotation_supported: true,
                rotations: Arc::new(Mutex::new(Vec::new())),
            },
            statuses: RuntimeStatus::default(),
        }
    }

    pub(crate) fn without_rotation(mut self) -> Self {
        self.sources.rotation_supported = false;
        self
    }

    pub(crate) fn stall_probe(&mut self, port: u16) -> Arc<OperationPause> {
        let gate =
            Arc::new(OperationPause { reached: Semaphore::new(0), resume: Semaphore::new(0) });
        self.sources.stalled_port = Some((port, gate.clone()));
        gate
    }

    pub(crate) fn set_head(&self, head: BlockNumber) {
        self.sources.finalized_head.store(head, Ordering::Relaxed);
    }

    pub(crate) fn set_probe_failure(&self, failed: bool) {
        self.sources.fail_probe.store(failed, Ordering::Relaxed);
    }

    pub(crate) fn failing_probe(self) -> Self {
        self.set_probe_failure(true);
        self
    }

    pub(crate) fn config() -> SupervisorConfig {
        SupervisorConfig {
            max_commit_rows: NonZeroUsize::new(1000).unwrap(),
            prepared_bytes: NonZeroUsize::new(64 << 20).unwrap(),
            batch_size: NonZeroU64::new(10).expect("non-zero"),
            poll_interval: Duration::from_millis(5),
            block_concurrency: NonZeroUsize::new(2).expect("non-zero"),
            storage_write_concurrency: NonZeroUsize::new(2).expect("non-zero"),
        }
    }

    pub(crate) fn dependencies(&self) -> SupervisorDependencies {
        SupervisorDependencies {
            storage: self.storage.clone(),
            sink: Arc::new(NoopSink),
            source_factory: Arc::new(self.sources.clone()),
            cache_factory: Arc::new(TestCacheFactory),
            statuses: self.statuses.clone(),
            telemetry: Arc::new(NoopTelemetry),
        }
    }

    pub(crate) fn handle(&self) -> SupervisorHandle {
        Supervisor::new(Self::config(), Vec::new(), self.dependencies()).handle()
    }
}

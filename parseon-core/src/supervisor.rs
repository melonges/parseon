use std::collections::HashMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use tokio::sync::{Mutex, MutexGuard, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;

use super::ports::{
    BlockCacheFactory, BlockSource, BlockSourceFactory, RegisteredChain, Sink, Storage, Telemetry,
};
use super::status::{ChainStatus, RuntimeStatus, WorkerState};
use super::worker::{self, WorkerConfig, WorkerDependencies};
use super::{BlockNumber, ChainId, Url};

#[derive(Debug, Clone, Copy)]
pub struct SupervisorConfig {
    pub max_commit_rows: NonZeroUsize,
    pub prepared_bytes: NonZeroUsize,
    pub batch_size: NonZeroU64,
    pub poll_interval: Duration,
    pub block_concurrency: NonZeroUsize,
    pub storage_write_concurrency: NonZeroUsize,
}

struct WorkerRuntime {
    cancel: CancellationToken,
    handle: JoinHandle<()>,
    rpc_url: Url,
    source: Arc<dyn BlockSource>,
}

async fn stop_worker(runtime: WorkerRuntime) {
    runtime.cancel.cancel();
    if let Err(error) = runtime.handle.await {
        tracing::error!(error = %error, "worker task failed while stopping");
    }
}

async fn shutdown_workers(workers: HashMap<ChainId, WorkerRuntime>) {
    for runtime in workers.values() {
        runtime.cancel.cancel();
    }

    for (chain_id, runtime) in workers {
        if let Err(error) = runtime.handle.await {
            tracing::error!(
                chain_id,
                error = %error,
                "worker task failed during shutdown"
            );
        }
    }
}

const MAX_PROBES: usize = 8;
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

struct DesiredChain {
    registration: Arc<RegisteredChain>,
    retry_at: Instant,
    failures: u32,
    probe: Arc<Semaphore>,
}

fn registry_status(registration: &RegisteredChain) -> ChainStatus {
    if registration.enabled {
        return ChainStatus::starting(registration.chain.id, None);
    }
    let status = ChainStatus::disabled(registration.chain.id);
    if registration.suspended
        && let Some(conflict) = &registration.last_conflict
    {
        status.record_suspension(conflict);
    }
    status
}

impl DesiredChain {
    fn new(registration: RegisteredChain) -> Self {
        Self {
            registration: Arc::new(registration),
            retry_at: Instant::now(),
            failures: 0,
            probe: Arc::new(Semaphore::new(1)),
        }
    }
}

#[derive(Default)]
struct ControlPlane {
    closed: bool,
    desired: HashMap<ChainId, DesiredChain>,
    workers: HashMap<ChainId, WorkerRuntime>,
}

struct SupervisorShared {
    config: SupervisorConfig,
    storage: Arc<dyn Storage>,
    sink: Arc<dyn Sink>,
    source_factory: Arc<dyn BlockSourceFactory>,
    cache_factory: Arc<dyn BlockCacheFactory>,
    statuses: RuntimeStatus,
    telemetry: Arc<dyn Telemetry>,
    storage_writes: Arc<Semaphore>,
    history_writes: Arc<Semaphore>,
    probes: Semaphore,
    mutations: Mutex<()>,
    control: Mutex<ControlPlane>,
}

#[derive(Clone)]
pub struct SupervisorHandle {
    shared: Arc<SupervisorShared>,
}

impl SupervisorHandle {
    fn new(
        config: SupervisorConfig,
        dependencies: SupervisorDependencies,
        chains: Vec<RegisteredChain>,
    ) -> Self {
        let mut control = ControlPlane::default();
        for chain in chains {
            dependencies.statuses.replace(registry_status(&chain));
            control.desired.insert(chain.chain.id, DesiredChain::new(chain));
        }
        let storage_write_concurrency = config.storage_write_concurrency.get();
        Self {
            shared: Arc::new(SupervisorShared {
                config,
                storage: dependencies.storage,
                sink: dependencies.sink,
                source_factory: dependencies.source_factory,
                cache_factory: dependencies.cache_factory,
                statuses: dependencies.statuses,
                telemetry: dependencies.telemetry,
                storage_writes: Arc::new(Semaphore::new(storage_write_concurrency)),
                history_writes: Arc::new(Semaphore::new(
                    storage_write_concurrency.saturating_sub(1).max(1),
                )),
                mutations: Mutex::new(()),
                probes: Semaphore::new(MAX_PROBES),
                control: Mutex::new(control),
            }),
        }
    }

    pub(crate) async fn lock_mutations(&self) -> MutexGuard<'_, ()> {
        self.shared.mutations.lock().await
    }

    pub async fn apply(&self, registered: RegisteredChain) {
        let chain_id = registered.chain.id;
        let mut control = self.shared.control.lock().await;
        if control.closed {
            return;
        }
        let enabled = registered.enabled;
        let suspended = self
            .shared
            .statuses
            .get(chain_id)
            .is_some_and(|s| s.worker_state == WorkerState::Suspended);
        if enabled
            && !suspended
            && let Some(runtime) = control.workers.get_mut(&chain_id)
            && !runtime.handle.is_finished()
        {
            if runtime.rpc_url == registered.rpc_url {
                control.desired.insert(chain_id, DesiredChain::new(registered));
                return;
            }
            if matches!(
                timeout(PROBE_TIMEOUT, runtime.source.set_rpc_url(&registered.rpc_url)).await,
                Ok(Ok(()))
            ) {
                runtime.rpc_url = registered.rpc_url.clone();
                control.desired.insert(chain_id, DesiredChain::new(registered));
                tracing::info!(chain_id, "worker RPC endpoint rotated");
                return;
            }
        }
        if let Some(runtime) = control.workers.remove(&chain_id) {
            stop_worker(runtime).await;
        }
        self.shared.statuses.replace(registry_status(&registered));
        control.desired.insert(chain_id, DesiredChain::new(registered));
        drop(control);
        if enabled {
            self.reconcile_chain(chain_id).await;
        }
    }

    pub async fn retire(&self, chain_id: ChainId) {
        let mut control = self.shared.control.lock().await;
        control.desired.remove(&chain_id);
        if let Some(runtime) = control.workers.remove(&chain_id) {
            stop_worker(runtime).await;
        }
        self.shared.statuses.remove(chain_id);
    }

    async fn refresh_registry(&self) {
        let _mutation = self.lock_mutations().await;
        let Ok(Ok(chains)) =
            timeout(PROBE_TIMEOUT, self.shared.storage.list_registered_chains()).await
        else {
            tracing::warn!("could not refresh chain registry");
            return;
        };
        let mut current = self
            .shared
            .control
            .lock()
            .await
            .desired
            .iter()
            .map(|(id, desired)| (*id, desired.registration.clone()))
            .collect::<HashMap<_, _>>();
        for registered in chains {
            if current.remove(&registered.chain.id).as_deref() != Some(&registered) {
                self.apply(registered).await;
            }
        }
        for removed in current.keys() {
            self.retire(*removed).await;
        }
    }

    pub async fn shutdown(&self) {
        let workers = {
            let mut control = self.shared.control.lock().await;
            control.closed = true;
            control.desired.clear();
            std::mem::take(&mut control.workers)
        };
        shutdown_workers(workers).await;
    }

    async fn prepare_source(
        &self,
        registered: &RegisteredChain,
    ) -> anyhow::Result<(Arc<dyn BlockSource>, BlockNumber)> {
        let source = self
            .shared
            .source_factory
            .connect(&registered.rpc_url)
            .map_err(|_| anyhow::anyhow!("RPC endpoint configuration is invalid"))?;
        let probe = worker::probe_source(source.as_ref())
            .await
            .map_err(|_| anyhow::anyhow!("RPC endpoint validation failed"))?;
        if probe.chain_id != registered.chain.id {
            anyhow::bail!("RPC endpoint returned a different chain ID");
        }
        registered
            .anchor
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("chain requires a trusted checkpoint"))?
            .verify(source.as_ref(), registered.chain, probe.finalized_head)
            .await
            .map_err(|error| {
                error.downcast::<crate::CheckpointMismatch>().map_or_else(
                    |_| anyhow::anyhow!("RPC endpoint failed finalized checkpoint verification"),
                    anyhow::Error::new,
                )
            })?;
        if let Some(boundary) = self.shared.storage.published_boundary(registered.chain).await? {
            boundary.verify(source.as_ref(), probe.finalized_head).await.map_err(|error| {
                error.downcast::<crate::CheckpointMismatch>().map_or_else(
                    |_| {
                        anyhow::anyhow!(
                            "RPC endpoint failed newest published boundary verification"
                        )
                    },
                    anyhow::Error::new,
                )
            })?;
        }
        Ok((source, probe.finalized_head))
    }

    async fn reconcile_chain(&self, chain_id: ChainId) {
        let (registered, _chain_probe) = {
            let mut control = self.shared.control.lock().await;
            if let Some(runtime) = control.workers.get(&chain_id) {
                if !runtime.handle.is_finished() {
                    return;
                }
                control.workers.remove(&chain_id);
                tracing::warn!(chain_id, "worker exited unexpectedly");
            }
            let Some(desired) = control.desired.get_mut(&chain_id) else { return };
            if !desired.registration.enabled || desired.retry_at > Instant::now() {
                return;
            }
            let Ok(permit) = desired.probe.clone().try_acquire_owned() else { return };
            (desired.registration.clone(), permit)
        };
        let prepared = {
            let _permit = self.shared.probes.acquire().await.expect("probe semaphore stays open");
            timeout(PROBE_TIMEOUT, self.prepare_source(&registered))
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("RPC endpoint validation timed out")))
        };
        let mut control = self.shared.control.lock().await;
        let Some(desired) = control.desired.get_mut(&chain_id) else { return };
        if !Arc::ptr_eq(&desired.registration, &registered) {
            return;
        }
        match prepared {
            Ok((source, finalized_head)) => {
                desired.failures = 0;
                let runtime = self.spawn_worker(&registered, source, finalized_head);
                control.workers.insert(chain_id, runtime);
            }
            Err(error) => {
                if let Some(conflict) = error.downcast_ref::<crate::CheckpointMismatch>() {
                    let result = timeout(
                        PROBE_TIMEOUT,
                        self.shared.storage.suspend_chain(
                            *conflict,
                            crate::ports::SuspensionFence::Endpoint(&registered.rpc_url),
                        ),
                    )
                    .await;
                    if matches!(result, Ok(Ok(true))) {
                        let registration = Arc::make_mut(&mut desired.registration);
                        registration.enabled = false;
                        registration.suspended = true;
                        registration.last_conflict = Some(*conflict);
                        let status = ChainStatus::disabled(chain_id);
                        status.record_suspension(conflict);
                        self.shared.statuses.replace(status);
                        return;
                    }
                }
                let message = error.to_string();
                let base_ms = 500_u64 << desired.failures.min(6);
                let jitter_ms = chain_id
                    .wrapping_mul(2_654_435_761)
                    .wrapping_add(u64::from(desired.failures) * 157)
                    % (base_ms / 2);
                desired.retry_at = Instant::now() + Duration::from_millis(base_ms + jitter_ms);
                desired.failures = desired.failures.saturating_add(1);
                tracing::warn!(chain_id, error = message, "worker start failed");
                self.shared.statuses.replace(ChainStatus::degraded(chain_id, message));
            }
        }
    }

    fn spawn_worker(
        &self,
        registered: &RegisteredChain,
        source: Arc<dyn BlockSource>,
        finalized_head: BlockNumber,
    ) -> WorkerRuntime {
        let chain = registered.chain;
        let status = ChainStatus::starting(chain.id, Some(finalized_head));
        self.shared.statuses.replace(status.clone());
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(worker::run(
            WorkerConfig {
                max_commit_rows: self.shared.config.max_commit_rows.get(),
                prepared_bytes: self.shared.config.prepared_bytes.get(),
                chain,
                batch_size: self.shared.config.batch_size,
                block_concurrency: self.shared.config.block_concurrency,
                poll_interval: self.shared.config.poll_interval,
            },
            WorkerDependencies {
                storage: self.shared.storage.clone(),
                source: source.clone(),
                cache: self.shared.cache_factory.create(),
                storage_writes: self.shared.storage_writes.clone(),
                history_writes: self.shared.history_writes.clone(),
                sink: self.shared.sink.clone(),
                telemetry: self.shared.telemetry.clone(),
            },
            status,
            cancel.clone(),
        ));
        tracing::info!(chain_id = chain.id, "worker spawned");
        WorkerRuntime { cancel, handle, rpc_url: registered.rpc_url.clone(), source }
    }
}

pub struct Supervisor {
    handle: SupervisorHandle,
}

pub struct SupervisorDependencies {
    pub storage: Arc<dyn Storage>,
    pub sink: Arc<dyn Sink>,
    pub source_factory: Arc<dyn BlockSourceFactory>,
    pub cache_factory: Arc<dyn BlockCacheFactory>,
    pub statuses: RuntimeStatus,
    pub telemetry: Arc<dyn Telemetry>,
}

impl Supervisor {
    #[must_use]
    pub fn new(
        config: SupervisorConfig,
        chains: Vec<RegisteredChain>,
        dependencies: SupervisorDependencies,
    ) -> Self {
        Self { handle: SupervisorHandle::new(config, dependencies, chains) }
    }

    #[must_use]
    pub fn handle(&self) -> SupervisorHandle {
        self.handle.clone()
    }

    async fn reconcile(&self) {
        let chain_ids =
            self.handle.shared.control.lock().await.desired.keys().copied().collect::<Vec<_>>();
        let handle = self.handle.clone();
        stream::iter(chain_ids)
            .for_each_concurrent(MAX_PROBES, move |id| {
                let handle = handle.clone();
                async move { handle.reconcile_chain(id).await }
            })
            .await;
    }

    pub async fn run(self, cancel: CancellationToken) {
        tracing::info!("chain supervisor started");
        let mut timer = tokio::time::interval(Duration::from_millis(500));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut registry_timer = tokio::time::interval_at(
            Instant::now() + Duration::from_secs(3),
            Duration::from_secs(3),
        );
        registry_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let workers = async {
            loop {
                timer.tick().await;
                self.reconcile().await;
            }
        };
        let registry = async {
            loop {
                registry_timer.tick().await;
                self.handle.refresh_registry().await;
            }
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => {}
            () = workers => {}
            () = registry => {}
        }
        self.handle.shutdown().await;
        tracing::info!("chain supervisor stopped");
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio_util::sync::CancellationToken;

    use super::{Supervisor, SupervisorHandle, WorkerRuntime, shutdown_workers, stop_worker};
    use crate::ports::{BlockSourceFactory, RegisteredChain};
    use crate::status::WorkerState;
    use crate::testkit::{TestContext, url, wait_for};
    use crate::{Chain, ChainId};

    fn registered(chain_id: ChainId, rpc_url: &str, enabled: bool) -> RegisteredChain {
        RegisteredChain {
            suspended: false,
            last_conflict: None,
            anchor: Some(crate::ChainAnchor {
                genesis_hash: crate::B256::ZERO,
                checkpoint_number: 0,
                checkpoint_hash: crate::B256::ZERO,
            }),
            chain: Chain::new(chain_id),
            rpc_url: url(rpc_url),
            enabled,
        }
    }

    async fn running_worker_count(handle: &SupervisorHandle) -> usize {
        handle.shared.control.lock().await.workers.len()
    }

    fn test_runtime(context: &TestContext, cancel: CancellationToken) -> WorkerRuntime {
        WorkerRuntime {
            cancel: cancel.clone(),
            handle: tokio::spawn(async move { cancel.cancelled().await }),
            rpc_url: url("http://localhost:8545"),
            source: context
                .sources
                .connect(&url("http://localhost:8545"))
                .expect("test source connects"),
        }
    }

    #[tokio::test]
    async fn shutdown_cancels_all_workers_before_awaiting_them() {
        let first_cancel = CancellationToken::new();
        let second_cancel = CancellationToken::new();
        let observed_collective_cancellation = Arc::new(AtomicUsize::new(0));

        let spawn_probe = |cancel: &CancellationToken, other: &CancellationToken| {
            let cancel = cancel.clone();
            let other = other.clone();
            let observed = observed_collective_cancellation.clone();
            tokio::spawn(async move {
                cancel.cancelled().await;
                if other.is_cancelled() {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
            })
        };

        let context = TestContext::new();
        let dummy_source = || {
            context.sources.connect(&url("http://localhost:8545")).expect("test source connects")
        };
        let workers = HashMap::from([
            (
                1,
                WorkerRuntime {
                    cancel: first_cancel.clone(),
                    handle: spawn_probe(&first_cancel, &second_cancel),
                    rpc_url: url("http://localhost:8545"),
                    source: dummy_source(),
                },
            ),
            (
                2,
                WorkerRuntime {
                    cancel: second_cancel.clone(),
                    handle: spawn_probe(&second_cancel, &first_cancel),
                    rpc_url: url("http://localhost:8545"),
                    source: dummy_source(),
                },
            ),
        ]);

        shutdown_workers(workers).await;

        assert_eq!(observed_collective_cancellation.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn apply_starts_disables_and_reenables_a_chain_without_restart() {
        let context = TestContext::new();
        let handle = context.handle();

        handle.apply(registered(1, "http://localhost:8545", true)).await;
        assert_eq!(running_worker_count(&handle).await, 1);
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;

        handle.apply(registered(1, "http://localhost:8545", false)).await;
        assert_eq!(running_worker_count(&handle).await, 0);
        assert_eq!(context.statuses.snapshot()[0].worker_state, WorkerState::Disabled);

        handle.apply(registered(1, "http://localhost:8545", true)).await;
        assert_eq!(running_worker_count(&handle).await, 1);
        assert!(context.statuses.snapshot()[0].enabled);

        handle.shutdown().await;
        assert_eq!(running_worker_count(&handle).await, 0);
    }

    #[tokio::test]
    async fn apply_rotates_the_rpc_url_without_stopping_the_worker() {
        let context = TestContext::new();
        let handle = context.handle();

        handle.apply(registered(1, "http://localhost:8545", true)).await;
        let cancel = {
            let control = handle.shared.control.lock().await;
            control.workers.get(&1).expect("worker is running").cancel.clone()
        };

        handle.apply(registered(1, "http://localhost:9545", true)).await;

        assert!(!cancel.is_cancelled(), "rotation must not stop the worker");
        assert_eq!(running_worker_count(&handle).await, 1);
        assert_eq!(
            context.sources.rotations(),
            vec![url("http://localhost:9545")],
            "the running source must rotate in place"
        );
        let control = handle.shared.control.lock().await;
        let runtime = control.workers.get(&1).expect("worker is running");
        assert_eq!(runtime.rpc_url, url("http://localhost:9545"));
    }

    #[tokio::test]
    async fn apply_restarts_the_worker_when_rotation_is_unsupported() {
        let context = TestContext::new().without_rotation();
        let handle = context.handle();

        handle.apply(registered(1, "http://localhost:8545", true)).await;
        let cancel = {
            let control = handle.shared.control.lock().await;
            control.workers.get(&1).expect("worker is running").cancel.clone()
        };

        handle.apply(registered(1, "http://localhost:9545", true)).await;

        assert!(cancel.is_cancelled(), "the old worker must stop when rotation is unsupported");
        assert_eq!(running_worker_count(&handle).await, 1);
        assert_eq!(context.sources.rotations(), Vec::<url::Url>::new());
        let control = handle.shared.control.lock().await;
        let runtime = control.workers.get(&1).expect("worker is running");
        assert_eq!(runtime.rpc_url, url("http://localhost:9545"));
    }

    #[tokio::test]
    async fn apply_marks_a_chain_degraded_when_its_source_fails_validation() {
        let context = TestContext::new().failing_probe();
        let handle = context.handle();

        handle.apply(registered(1, "http://localhost:8545", true)).await;

        assert_eq!(running_worker_count(&handle).await, 0);
        let snapshot = context.statuses.snapshot();
        assert_eq!(snapshot[0].worker_state, WorkerState::Degraded);
        assert_eq!(snapshot[0].last_error.as_deref(), Some("RPC endpoint validation failed"));
    }

    #[tokio::test]
    async fn a_stalled_startup_probe_allows_other_chains_to_poll() {
        let mut context = TestContext::new();
        let stalled = context.stall_probe(9555);
        let supervisor = Supervisor::new(
            TestContext::config(),
            vec![
                registered(2, "http://localhost:9555", true),
                registered(1, "http://localhost:8545", true),
            ],
            context.dependencies(),
        );
        let cancel = CancellationToken::new();
        let task = tokio::spawn(supervisor.run(cancel.clone()));
        stalled.wait_until_reached().await;
        wait_for(|| {
            context.statuses.get(1).is_some_and(|s| s.worker_state == WorkerState::Running)
        })
        .await;
        assert!(context.storage.load_monitor_calls() > 0);
        cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn refresh_restores_a_worker_after_an_uncommitted_deletion() {
        use crate::commands::CreateChain;
        use crate::services::ChainService;
        let context = TestContext::new();
        let supervisor = Supervisor::new(TestContext::config(), Vec::new(), context.dependencies());
        let service = ChainService::new(
            context.storage.clone(),
            Arc::new(context.sources.clone()),
            supervisor.handle(),
        );
        service
            .create(CreateChain { rpc_url: url("http://localhost:8545"), enabled: true })
            .await
            .unwrap();
        context.storage.fail_next_delete.store(true, Ordering::Relaxed);
        assert!(service.delete(1).await.is_err());
        assert!(context.statuses.snapshot().is_empty());
        supervisor.handle.refresh_registry().await;
        wait_for(|| {
            context.statuses.get(1).is_some_and(|s| s.worker_state == WorkerState::Running)
        })
        .await;
        supervisor.handle.shutdown().await;
    }

    #[tokio::test]
    async fn startup_retries_an_unavailable_endpoint_until_it_recovers() {
        let context = TestContext::new().failing_probe();
        let supervisor = Supervisor::new(
            TestContext::config(),
            vec![registered(1, "http://localhost:8545", true)],
            context.dependencies(),
        );
        let cancel = CancellationToken::new();
        let task = tokio::spawn(supervisor.run(cancel.clone()));
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Degraded).await;
        context.set_probe_failure(false);
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;
        assert!(context.storage.load_monitor_calls() > 0);
        cancel.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn retire_stops_the_worker_and_removes_its_status() {
        let context = TestContext::new();
        let handle = context.handle();

        handle.apply(registered(1, "http://localhost:8545", true)).await;
        assert_eq!(context.statuses.snapshot().len(), 1);

        handle.retire(1).await;

        assert_eq!(running_worker_count(&handle).await, 0);
        assert!(context.statuses.snapshot().is_empty());

        handle.retire(1).await;
        assert!(context.statuses.snapshot().is_empty());
    }

    #[tokio::test]
    async fn shutdown_closes_the_control_plane_before_draining_workers() {
        let context = TestContext::new();
        let handle = context.handle();
        handle.apply(registered(1, "http://localhost:8545", true)).await;

        handle.shutdown().await;
        handle.apply(registered(2, "http://localhost:8545", true)).await;

        let control = handle.shared.control.lock().await;
        assert!(control.closed);
        assert!(control.workers.is_empty());
        assert!(context.statuses.snapshot().iter().all(|status| status.chain_id != 2));
    }

    #[tokio::test]
    async fn stop_worker_cancels_and_awaits_the_task() {
        let context = TestContext::new();
        let cancel = CancellationToken::new();
        let runtime = test_runtime(&context, cancel.clone());

        stop_worker(runtime).await;

        assert!(cancel.is_cancelled());
    }

    #[tokio::test]
    async fn run_applies_startup_chains_and_shuts_down_workers() {
        let context = TestContext::new();
        let supervisor = Supervisor::new(
            TestContext::config(),
            vec![
                registered(1, "http://localhost:8545", true),
                registered(2, "http://localhost:8545", false),
            ],
            context.dependencies(),
        );
        let statuses = context.statuses.clone();
        let handle = supervisor.handle();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(supervisor.run(cancel.clone()));

        wait_for(|| statuses.snapshot().len() == 2).await;
        assert_eq!(statuses.snapshot()[1].worker_state, WorkerState::Disabled);

        cancel.cancel();
        task.await.expect("supervisor task finishes");

        assert_eq!(running_worker_count(&handle).await, 0);
        assert_eq!(statuses.snapshot().len(), 2, "shutdown keeps status records");
    }
}

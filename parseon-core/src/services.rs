use std::sync::Arc;

use anyhow::Context;

use crate::abi::{TargetSpec, parse_target_signature};
use crate::commands::{CreateChain, CreateMonitor, PreviewFilter, UpdateChain};
use crate::filter::{self, FilterDefinition, FilterPreview};
use crate::ports::storage::{DefinitionMetadata, ManifestIdentity, RegistryError};
use crate::ports::{
    BlockSourceFactory, ChainRecord, ChainUpdate, NewChain, NewMonitor, RegisteredChain, Storage,
};
use crate::supervisor::SupervisorHandle;
use crate::views::{ChainView, MonitorView};
use crate::{
    Address, CallTarget, Chain, ChainAnchor, ChainId, EventTarget, MonitorId, Target, Url, worker,
};

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct InvalidCommand(String);

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct InvalidFilter(String);

fn invalid(message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(InvalidCommand(message.into()))
}

#[derive(Clone)]
pub struct ChainService {
    storage: Arc<dyn Storage>,
    sources: Arc<dyn BlockSourceFactory>,
    supervisor: SupervisorHandle,
}

impl ChainService {
    pub fn new(
        storage: Arc<dyn Storage>,
        sources: Arc<dyn BlockSourceFactory>,
        supervisor: SupervisorHandle,
    ) -> Self {
        Self { storage, sources, supervisor }
    }

    pub async fn check_ready(&self) -> anyhow::Result<()> {
        self.storage.check_ready().await
    }

    async fn validate_source(
        &self,
        rpc_url: &Url,
        expected: Option<&ChainRecord>,
    ) -> anyhow::Result<(Chain, ChainAnchor)> {
        let source = self
            .sources
            .connect(rpc_url)
            .map_err(|_| invalid("RPC endpoint configuration is invalid"))?;
        let probe = worker::probe_source(source.as_ref())
            .await
            .map_err(|_| invalid("RPC endpoint validation failed"))?;
        let chain = Chain::new(probe.chain_id);
        if expected.is_some_and(|expected| expected.chain != chain) {
            return Err(invalid("RPC endpoint returned a different chain ID"));
        }
        if expected.is_some()
            && let Some(boundary) = self.storage.published_boundary(chain).await?
        {
            boundary.verify(source.as_ref(), probe.finalized_head).await.map_err(|_| {
                invalid("RPC endpoint failed newest published boundary verification")
            })?;
        }
        if let Some(fault) = expected.and_then(|record| record.last_conflict) {
            if probe.finalized_head < fault.number {
                return Err(invalid("RPC endpoint is behind the conflicting finalized height"));
            }
            let observed = source.block_ref(chain, fault.number).await.map_err(|_| {
                invalid("RPC endpoint failed to return the conflicting finalized height")
            })?;
            if observed.hash != fault.expected {
                return Err(invalid(
                    "RPC endpoint still disagrees with the durable finalized hash",
                ));
            }
        }
        let anchor = if let Some(anchor) = expected.and_then(|record| record.anchor) {
            anchor
                .verify(source.as_ref(), chain, probe.finalized_head)
                .await
                .map_err(|_| invalid("RPC endpoint failed finalized checkpoint verification"))?;
            anchor
        } else {
            ChainAnchor::capture(source.as_ref(), chain).await.map_err(|_| {
                invalid("RPC endpoint did not supply the required genesis and finalized headers")
            })?
        };
        Ok((chain, anchor))
    }

    pub async fn create(&self, command: CreateChain) -> anyhow::Result<ChainView> {
        let (chain, anchor) = self.validate_source(&command.rpc_url, None).await?;
        let _mutation = self.supervisor.lock_mutations().await;
        let record = self
            .storage
            .create_chain(NewChain {
                chain,
                anchor,
                rpc_url: command.rpc_url,
                enabled: command.enabled,
            })
            .await
            .context("create chain")?;
        self.supervisor.apply(registered(&record)).await;
        Ok(record.into())
    }

    pub async fn list(&self) -> anyhow::Result<Vec<ChainView>> {
        Ok(self
            .storage
            .list_chains()
            .await
            .context("list chains")?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn get(&self, chain_id: ChainId) -> anyhow::Result<ChainView> {
        let chain = Chain::new(chain_id);
        self.storage.get_chain(chain).await.context("get chain").map(Into::into)
    }

    pub async fn update(
        &self,
        chain_id: ChainId,
        command: UpdateChain,
    ) -> anyhow::Result<ChainView> {
        if command.rpc_url.is_none() && command.enabled.is_none() {
            return Err(invalid("at least one of rpc_url or enabled is required"));
        }
        let chain = Chain::new(chain_id);
        let _mutation = self.supervisor.lock_mutations().await;
        let existing = self.storage.get_chain(chain).await.context("get chain before update")?;
        let verification_url = command.rpc_url.as_ref().or_else(|| {
            (existing.last_conflict.is_some() && command.enabled == Some(true))
                .then_some(&existing.rpc_url)
        });
        let anchor = match verification_url {
            Some(url) => Some(self.validate_source(url, Some(&existing)).await?.1),
            None => None,
        };
        let record = self
            .storage
            .update_chain(
                chain,
                ChainUpdate {
                    observed_url: existing.rpc_url.clone(),
                    observed_conflict: existing.last_conflict,
                    anchor,
                    rpc_url: command.rpc_url,
                    enabled: command.enabled,
                },
            )
            .await
            .context("update chain")?;
        self.supervisor.apply(registered(&record)).await;
        Ok(record.into())
    }

    pub async fn delete(&self, chain_id: ChainId) -> anyhow::Result<()> {
        let chain = Chain::new(chain_id);
        let _mutation = self.supervisor.lock_mutations().await;
        self.supervisor.retire(chain.id).await;
        self.storage.delete_chain(chain).await.context("delete chain")
    }
}

fn registered(record: &ChainRecord) -> RegisteredChain {
    RegisteredChain {
        chain: record.chain,
        anchor: record.anchor,
        suspended: record.suspended,
        last_conflict: record.last_conflict,
        rpc_url: record.rpc_url.clone(),
        enabled: record.enabled,
    }
}

#[derive(Clone)]
pub struct MonitorService {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) sources: Arc<dyn BlockSourceFactory>,
}

impl MonitorService {
    pub fn new(storage: Arc<dyn Storage>, sources: Arc<dyn BlockSourceFactory>) -> Self {
        Self { storage, sources }
    }

    pub async fn deletion_impact(
        &self,
        target: crate::ports::DeletionTarget,
    ) -> anyhow::Result<crate::ports::DeletionImpact> {
        self.storage.deletion_impact(target).await
    }

    pub async fn count(&self) -> anyhow::Result<usize> {
        self.storage.count_monitors().await.context("count monitors")
    }

    pub async fn create(
        &self,
        command: CreateMonitor,
        max_backfill: Option<u64>,
    ) -> anyhow::Result<MonitorView> {
        let (monitor, _) = self.prepare_monitor(command, max_backfill, None, false).await?;
        self.storage.create_monitor(monitor).await.context("create monitor").map(Into::into)
    }

    pub(crate) async fn prepare_monitor(
        &self,
        command: CreateMonitor,
        max_backfill: Option<u64>,
        manifest: Option<ManifestIdentity>,
        estimate: bool,
    ) -> anyhow::Result<(NewMonitor, Option<u64>)> {
        let chain = Chain::new(command.chain_id);
        let target = if let Some(signature) = command.signature.as_deref() {
            parse_target(command.address, signature)?
        } else {
            if command.decode_policy != crate::monitor::DecodePolicy::Strict {
                return Err(invalid("address activity does not accept ABI options"));
            }
            Target::AddressActivity(command.address)
        };
        let activation = command.activation.unwrap_or_default();
        activation.validate(&target).map_err(invalid)?;
        let start = command.start_block.or(activation.from.map(|position| position.block_number));
        let end = command.end_block.or(activation.until.map(|position| position.block_number));
        if activation.from.zip(start).is_some_and(|(pos, bound)| pos.block_number != bound)
            || activation.until.zip(end).is_some_and(|(pos, bound)| pos.block_number != bound)
        {
            return Err(invalid(
                "activation positions must match their explicit block range boundaries",
            ));
        }
        let filter = command
            .filter
            .map(|expression| FilterDefinition::prepare(expression, &target).map(|value| value.0))
            .transpose()
            .map_err(|error| InvalidFilter(error.to_string()))?;
        let registered = self.storage.get_chain(chain).await.context("get monitor chain")?;
        let head = if estimate || start.is_none() || max_backfill.is_some() {
            Some(
                self.sources
                    .connect(&registered.rpc_url)
                    .context("connect monitor chain block source")?
                    .finalized_head()
                    .await
                    .context("fetch monitor chain finalized head")?,
            )
        } else {
            None
        };
        let start_block = start.or(head).expect("start or finalized head is available");
        validate_range(start_block, end)?;
        if let (Some(limit), Some(head)) = (max_backfill, head) {
            let last = end.unwrap_or(head).min(head);
            if start_block <= last && last - start_block >= limit {
                return Err(invalid("historical range exceeds the operator backfill limit"));
            }
        }
        Ok((
            NewMonitor {
                definition: DefinitionMetadata {
                    activation,
                    ..DefinitionMetadata::from_fragment(command.signature, manifest)
                },
                decode_policy: command.decode_policy,
                chain,
                target,
                start_block,
                end_block: end,
                filter,
            },
            head,
        ))
    }

    async fn resolve_progress(
        &self,
        mut record: crate::ports::MonitorRecord,
    ) -> anyhow::Result<crate::ports::MonitorRecord> {
        if let Some(active) = record.active_revision {
            record.use_progress(&self.storage.get_monitor(active).await?);
        }
        Ok(record)
    }

    pub async fn plan_manifest(
        &self,
        version: u16,
        name: String,
        command: CreateMonitor,
    ) -> anyhow::Result<crate::views::ManifestPlan> {
        let identity = manifest_identity(version, name, &command)?;
        let existing = match self.storage.get_manifest(&identity.name).await? {
            Some(row) => Some(self.resolve_progress(row).await?),
            None => None,
        };
        let matches = existing
            .as_ref()
            .and_then(|row| row.definition.as_ref())
            .and_then(|d| d.manifest.as_ref())
            == Some(&identity);
        let (monitor, head) =
            self.prepare_monitor(command, None, Some(identity.clone()), true).await?;
        let head = head.expect("estimates have a finalized head");
        let (action, start) = match &existing {
            Some(row) if matches => ("unchanged", row.start_block),
            Some(_) => ("conflict", monitor.start_block),
            None => ("create", monitor.start_block),
        };
        let last = monitor.end_block.unwrap_or(head).min(head);
        let remaining_from = existing
            .as_ref()
            .filter(|_| matches)
            .and_then(|row| row.cursor)
            .map_or(start, |block| block.saturating_add(1));
        let source =
            self.sources.historical_source(monitor.chain, &monitor.target, remaining_from, head);
        let history_probe = self
            .history_probe(&monitor, (remaining_from <= last).then_some(remaining_from), head)
            .await;
        let target_hash = match monitor.target {
            Target::AddressActivity(_) => None,
            Target::Call(target) => Some(format!("{:#x}", target.selector)),
            Target::Event(target) => Some(format!("{:#x}", target.topic0)),
        };
        Ok(crate::views::ManifestPlan {
            history_probe,
            action,
            source,
            name: identity.name,
            target_hash,
            abi_hash: monitor.definition.abi_hash,
            existing_monitor_id: existing.map(|row| row.id.get()),
            start_block: start,
            finalized_head: head,
            scan_through: (remaining_from <= last).then_some(last),
            estimated_heights: last
                .checked_sub(remaining_from)
                .map_or(0, |diff| diff.saturating_add(1)),
        })
    }

    pub async fn apply_manifest(
        &self,
        version: u16,
        name: String,
        command: CreateMonitor,
        max_backfill: Option<u64>,
    ) -> anyhow::Result<MonitorView> {
        let identity = manifest_identity(version, name, &command)?;
        if let Some(existing) = self.storage.get_manifest(&identity.name).await? {
            let existing = self.resolve_progress(existing).await?;
            anyhow::ensure!(
                existing.definition.as_ref().and_then(|d| d.manifest.as_ref()) == Some(&identity),
                RegistryError::Conflict("manifest name belongs to a different definition")
            );
            return Ok(existing.into());
        }
        let (monitor, _) =
            self.prepare_monitor(command, max_backfill, Some(identity), false).await?;
        let row = self.storage.create_monitor(monitor).await.context("apply monitor manifest")?;
        Ok(self.resolve_progress(row).await?.into())
    }

    pub async fn list(&self, chain_id: Option<ChainId>) -> anyhow::Result<Vec<MonitorView>> {
        let chain = chain_id.map(Chain::new);
        let mut rows = self.storage.list_monitors(chain).await.context("list monitors")?;
        let revisions: std::collections::HashMap<_, _> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.definition.as_ref().is_some_and(|d| d.rebuild.is_some()))
            .map(|(index, row)| (row.id, index))
            .collect();
        for index in 0..rows.len() {
            if let Some(active) = rows[index].active_revision.and_then(|id| revisions.get(&id)) {
                let current = rows[*active].clone();
                rows[index].use_progress(&current);
            }
        }
        Ok(rows.into_iter().map(Into::into).collect())
    }

    pub async fn get(&self, id: MonitorId) -> anyhow::Result<MonitorView> {
        let row = self.storage.get_monitor(id).await.context("get monitor")?;
        Ok(self.resolve_progress(row).await?.into())
    }

    pub async fn coverage(
        &self,
        id: MonitorId,
        after: Option<u64>,
        limit: crate::commands::PageLimit,
    ) -> anyhow::Result<Vec<crate::ports::storage::CoverageSpan>> {
        self.storage.get_monitor(id).await?;
        let physical = self.storage.published_revision(id).await?.unwrap_or(id);
        self.storage.coverage(physical, after, limit.get()).await
    }

    pub async fn rejections(
        &self,
        id: MonitorId,
        after: Option<&str>,
        limit: crate::commands::PageLimit,
    ) -> anyhow::Result<crate::exception::RejectionPage> {
        let row = self.storage.get_monitor(id).await?;
        let physical = row.active_revision.unwrap_or(id);
        let after = after
            .map(|text| -> anyhow::Result<[u8; 25]> {
                let bytes = alloy::hex::decode_to_array::<_, 33>(text)
                    .map_err(|_| invalid("invalid rejection position"))?;
                anyhow::ensure!(
                    bytes[..8] == physical.get().to_be_bytes(),
                    crate::results::PageError::Stale
                );
                Ok(bytes[8..].try_into()?)
            })
            .transpose()?;
        let limit = limit.get();
        let mut rows = self.storage.rejections(physical, after, limit + 1).await?;
        let next = if rows.len() > usize::from(limit) {
            rows.truncate(usize::from(limit));
            rows.last().map(|row| {
                alloy::hex::encode([physical.get().to_be_bytes().as_slice(), &row.key()].concat())
            })
        } else {
            None
        };
        Ok(crate::exception::RejectionPage { revision: physical.get(), items: rows, next })
    }

    pub async fn exceptions(
        &self,
        id: MonitorId,
        after: Option<String>,
        limit: crate::commands::PageLimit,
        replay: bool,
    ) -> anyhow::Result<crate::exception::ExceptionPage> {
        let physical = self.storage.published_revision(id).await?.unwrap_or(id);
        let monitor = self.storage.get_monitor(physical).await?;
        if let Some(after) = &after
            && !(after.len() == 50
                && after.split('-').count() == 3
                && after.split('-').all(|field| {
                    field.len() == 16
                        && field.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                }))
        {
            return Err(invalid("invalid exception position"));
        }
        let limit = limit.get();
        let (unresolved_count, mut rows) =
            self.storage.exceptions(physical, after.as_deref().unwrap_or(""), limit + 1).await?;
        let next = if rows.len() > usize::from(limit) {
            rows.truncate(usize::from(limit));
            rows.last().map(crate::exception::DecodeException::position)
        } else {
            None
        };
        let items = rows
            .into_iter()
            .map(|candidate| {
                let replay = replay.then(|| {
                    candidate
                        .replay(&monitor)
                        .unwrap_or_else(|error| serde_json::json!({ "error": error.to_string() }))
                });
                crate::exception::ExceptionView {
                    position: candidate.position(),
                    candidate,
                    replay,
                }
            })
            .collect();
        Ok(crate::exception::ExceptionPage { unresolved_count, next, items })
    }

    pub async fn set_enabled(&self, id: MonitorId, enabled: bool) -> anyhow::Result<MonitorView> {
        self.storage.set_monitor_enabled(id, enabled).await.context("set monitor enabled state")?;
        self.get(id).await
    }

    pub async fn delete(&self, id: MonitorId) -> anyhow::Result<()> {
        self.storage.delete_monitor(id).await.context("delete monitor")
    }
}

pub(crate) fn manifest_identity(
    version: u16,
    name: String,
    command: &CreateMonitor,
) -> anyhow::Result<ManifestIdentity> {
    if version != 1 {
        return Err(invalid("unsupported manifest version"));
    }
    if name.is_empty()
        || name.len() > 128
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(invalid(
            "manifest name must be 1 to 128 ASCII letters, digits, dots, underscores or hyphens",
        ));
    }
    let bytes = serde_json::to_vec(&(version, command))?;
    Ok(ManifestIdentity { name, fingerprint: alloy::primitives::keccak256(bytes) })
}

pub fn preview_filter(command: PreviewFilter) -> anyhow::Result<FilterPreview> {
    let target = match (&command.sample, command.signature.as_deref()) {
        (filter::FilterSample::Call { to, .. }, Some(signature)) => parse_target(*to, signature)?,
        (filter::FilterSample::Event { emitter, .. }, Some(signature)) => {
            parse_target(*emitter, signature)?
        }
        (filter::FilterSample::Activity { address, .. }, None) => Target::AddressActivity(*address),
        _ => return Err(invalid("provide a signature for call and event samples only")),
    };
    filter::preview(&target, command.filter, command.sample)
        .map_err(|error| anyhow::Error::new(InvalidFilter(error.to_string())))
}

fn parse_target(address: Address, signature: &str) -> anyhow::Result<Target> {
    Ok(match parse_target_signature(signature).map_err(|error| invalid(error.to_string()))? {
        TargetSpec::Call(spec) => {
            Target::Call(CallTarget { address, selector: spec.selector, inputs: spec.params })
        }
        TargetSpec::Event(spec) => {
            Target::Event(EventTarget { address, topic0: spec.topic0, params: spec.params })
        }
    })
}

fn validate_range(start_block: u64, end_block: Option<u64>) -> anyhow::Result<()> {
    if end_block.is_some_and(|end| end < start_block) {
        return Err(invalid("end_block must be greater than or equal to start_block"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::{ChainService, validate_range};
    use crate::commands::{CreateChain, UpdateChain};
    use crate::status::WorkerState;
    use crate::testkit::{TestContext, url, wait_for};

    #[test]
    fn previews_typed_composite_equality_and_indexed_hashes() {
        use crate::commands::PreviewFilter;
        use crate::filter::FilterSample;
        let hash = crate::B256::repeat_byte(11);
        let sample = FilterSample::Event {
            block_number: 10,
            tx_hash: crate::B256::ZERO,
            emitter: crate::Address::ZERO,
            log_index: 0,
            params: [
                ("amounts".into(), serde_json::json!(["2", "3"])),
                ("pair".into(), serde_json::json!({"topic_hash": hash})),
            ]
            .into_iter()
            .collect(),
        };
        let expression = serde_json::json!({"and":[{"field":"params.amounts","op":"eq","value":["2","3"]},{"field":"params.pair","op":"eq","value":hash}]});
        let preview = super::preview_filter(PreviewFilter {
            signature: Some("event E(uint256[] amounts,uint256[2] indexed pair)".into()),
            filter: serde_json::from_value(expression).unwrap(),
            sample,
        })
        .unwrap();
        assert!(preview.matches);
    }

    #[test]
    fn validates_monitor_ranges() {
        assert!(validate_range(0, None).is_ok());
        assert!(validate_range(10, Some(10)).is_ok());
        assert!(validate_range(10, Some(9)).is_err());
    }

    fn service(context: &TestContext) -> ChainService {
        ChainService::new(
            context.storage.clone(),
            Arc::new(context.sources.clone()),
            context.handle(),
        )
    }

    fn create_chain(enabled: bool) -> CreateChain {
        CreateChain { rpc_url: url("http://localhost:8545"), enabled }
    }

    #[tokio::test]
    async fn create_starts_a_worker_for_an_enabled_chain() {
        let context = TestContext::new();
        let service = service(&context);

        let view = service.create(create_chain(true)).await.unwrap();

        assert_eq!(view.chain_id, 1);
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;
        let polls = context.storage.load_monitor_calls();
        wait_for(|| context.storage.load_monitor_calls() > polls).await;
    }

    #[tokio::test]
    async fn rejects_an_endpoint_with_a_conflicting_finalized_checkpoint() {
        use crate::ports::BlockSourceFactory;
        let context = TestContext::new();
        let service = service(&context);
        let registered = service.create(create_chain(false)).await.unwrap();
        let mut checkpoint = registered.anchor.unwrap();
        let endpoint = url("http://localhost:9545");
        let source = context.sources.connect(&endpoint).unwrap();
        let chain = crate::Chain::new(1);
        assert!(
            checkpoint
                .verify(source.as_ref(), chain, checkpoint.checkpoint_number - 1)
                .await
                .is_err()
        );
        checkpoint.checkpoint_hash = crate::B256::repeat_byte(1);
        assert!(
            checkpoint.verify(source.as_ref(), chain, checkpoint.checkpoint_number).await.is_err()
        );
        let mut genesis = registered.anchor.unwrap();
        genesis.genesis_hash = crate::B256::repeat_byte(1);
        assert!(genesis.verify(source.as_ref(), chain, genesis.checkpoint_number).await.is_err());
    }

    #[tokio::test]
    async fn refuses_a_fork_at_the_published_boundary_without_active_monitors_and_recovers() {
        use crate::ports::{ChainRepository, SuspensionFence};
        let context = TestContext::new();
        let service = service(&context);
        service.create(create_chain(true)).await.unwrap();
        context.set_head(200);
        let chain = crate::Chain::new(1);
        let boundary = crate::BlockRef {
            chain,
            number: 155,
            hash: crate::B256::ZERO,
            parent_hash: crate::B256::ZERO,
        };
        *context.storage.boundary.lock() = Some(boundary);
        let fork = crate::B256::repeat_byte(9);
        context.sources.history.lock().insert((9545, boundary.number), fork);
        let update =
            UpdateChain { rpc_url: Some(url("http://localhost:9545")), enabled: Some(true) };
        assert!(service.update(1, update.clone()).await.is_err());
        assert_eq!(
            context.storage.get_chain(chain).await.unwrap().rpc_url,
            url("http://localhost:8545")
        );
        let fault = crate::CheckpointMismatch {
            chain,
            number: boundary.number,
            expected: boundary.hash,
            observed: fork,
        };
        assert!(
            context
                .storage
                .suspend_chain(fault, SuspensionFence::Endpoint(&url("http://localhost:8545")))
                .await
                .unwrap()
        );
        assert!(service.update(1, update.clone()).await.is_err());
        assert!(context.storage.get_chain(chain).await.unwrap().suspended);
        context.sources.history.lock().clear();
        service.update(1, update).await.unwrap();
        let restored = context.storage.get_chain(chain).await.unwrap();
        assert!(restored.enabled && !restored.suspended);
        assert_eq!(restored.last_conflict, Some(fault));
    }

    #[tokio::test]
    async fn create_registers_a_disabled_chain_without_a_worker() {
        let context = TestContext::new();
        let service = service(&context);

        let view = service.create(create_chain(false)).await.unwrap();

        assert_eq!(view.chain_id, 1);
        assert!(!view.enabled);
        assert_eq!(context.statuses.snapshot()[0].worker_state, WorkerState::Disabled);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(context.storage.load_monitor_calls(), 0, "a disabled chain must not poll");
    }

    #[tokio::test]
    async fn update_applies_enable_disable_and_url_rotation_without_restart() {
        let context = TestContext::new();
        let service = service(&context);
        service.create(create_chain(true)).await.unwrap();
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;

        service
            .update(1, UpdateChain { rpc_url: Some(url("http://localhost:9545")), enabled: None })
            .await
            .unwrap();
        assert_eq!(context.sources.rotations(), vec![url("http://localhost:9545")]);
        assert!(context.statuses.snapshot()[0].enabled);

        service.update(1, UpdateChain { rpc_url: None, enabled: Some(false) }).await.unwrap();
        assert_eq!(context.statuses.snapshot()[0].worker_state, WorkerState::Disabled);
        let polls = context.storage.load_monitor_calls();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(context.storage.load_monitor_calls(), polls, "disabled chain must not poll");

        service.update(1, UpdateChain { rpc_url: None, enabled: Some(true) }).await.unwrap();
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;
    }

    #[tokio::test]
    async fn delete_retires_the_worker_before_removing_the_chain() {
        let context = TestContext::new();
        let service = service(&context);
        service.create(create_chain(true)).await.unwrap();
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;

        service.delete(1).await.unwrap();

        assert_eq!(context.storage.deleted_chains(), vec![1]);
        assert!(context.statuses.snapshot().is_empty(), "delete removes the status");
        let polls = context.storage.load_monitor_calls();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            context.storage.load_monitor_calls(),
            polls,
            "the retired worker must not poll after deletion"
        );
    }

    #[tokio::test]
    async fn concurrent_update_and_delete_remain_one_ordered_mutation() {
        let context = TestContext::new();
        let service = service(&context);
        service.create(create_chain(true)).await.unwrap();
        wait_for(|| context.statuses.snapshot()[0].worker_state == WorkerState::Running).await;

        let pause = context.storage.pause_next_update();
        let updating = {
            let service = service.clone();
            tokio::spawn(async move {
                service.update(1, UpdateChain { rpc_url: None, enabled: Some(false) }).await
            })
        };
        pause.wait_until_reached().await;

        let deleting = {
            let service = service.clone();
            tokio::spawn(async move { service.delete(1).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;

        assert!(context.storage.deleted_chains().is_empty(), "delete must wait for update apply");
        assert_eq!(context.statuses.snapshot()[0].worker_state, WorkerState::Running);

        pause.resume();
        updating.await.unwrap().unwrap();
        deleting.await.unwrap().unwrap();

        assert_eq!(context.storage.deleted_chains(), vec![1]);
        assert!(context.statuses.snapshot().is_empty());
    }
}

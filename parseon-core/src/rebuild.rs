use std::collections::{BTreeMap, VecDeque};

use anyhow::Context;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::commands::{CreateMonitor, PageLimit, ResultQuery};
use crate::ports::storage::{DefinitionMetadata, ManifestIdentity, RebuildOrigin, RegistryError};
use crate::ports::{MonitorRecord, NewMonitor, ResultRecord, Storage};
use crate::services::{MonitorService, manifest_identity};
use crate::views::MonitorView;
use crate::{B256, MonitorId};

#[derive(Serialize)]
pub struct Comparison {
    pub comparison_id: B256,
    pub original_id: u64,
    pub shadow_id: u64,
    pub through: u64,
    pub original_rows: u64,
    pub shadow_rows: u64,
    pub original_digest: B256,
    pub shadow_digest: B256,
    pub exceptions_match: bool,
    pub rejections: crate::exception::RejectionComparison,
    pub original_exceptions: u64,
    pub shadow_exceptions: u64,
    pub matches: bool,
    pub published: bool,
}

impl MonitorService {
    pub async fn start_rebuild(
        &self,
        id: MonitorId,
        replacement: Option<(u16, String, CreateMonitor)>,
    ) -> anyhow::Result<MonitorView> {
        let logical = self.storage.get_monitor(id).await?;
        anyhow::ensure!(
            logical.definition.as_ref().is_none_or(|d| d.rebuild.is_none()),
            RegistryError::Conflict("start a rebuild using the logical monitor ID")
        );
        let logical_manifest = logical.definition.as_ref().and_then(|d| d.manifest.clone());
        let row = match logical.active_revision {
            Some(active) => self.storage.get_monitor(active).await?,
            None => logical,
        };
        anyhow::ensure!(
            !row.enabled || row.completed,
            RegistryError::Conflict("pause the monitor before rebuilding")
        );
        let through =
            row.cursor.ok_or(RegistryError::Conflict("monitor has no published history"))?;
        let current_fingerprint = row
            .definition
            .as_ref()
            .and_then(|d| d.rebuild)
            .and_then(|r| r.definition_fingerprint)
            .or_else(|| logical_manifest.as_ref().map(|m| m.fingerprint));
        let (mut monitor, fingerprint) = if let Some((version, name, mut command)) = replacement {
            let identity = manifest_identity(version, name, &command)?;
            anyhow::ensure!(
                logical_manifest.as_ref().is_some_and(|m| m.name == identity.name),
                RegistryError::Conflict("a replacement manifest must name the original monitor")
            );
            command.start_block.get_or_insert(row.start_block);
            let (new, _) = self.prepare_monitor(command, None, None, false).await?;
            anyhow::ensure!(
                new.chain == row.chain
                    && new.start_block == row.start_block
                    && new.end_block == row.end_block,
                RegistryError::Conflict(
                    "a replacement must cover the original chain and block range"
                )
            );
            anyhow::ensure!(
                row.cursor_hash.is_some(),
                RegistryError::Conflict(
                    "verify legacy history with a matching rebuild before changing the definition"
                )
            );
            (new, Some(identity.fingerprint))
        } else {
            let new = NewMonitor {
                definition: row.definition.unwrap_or_else(|| DefinitionMetadata {
                    published: false,
                    activation: crate::monitor::Activation::default(),
                    abi_fragment: None,
                    abi_hash: None,
                    manifest: None,
                    rebuild: None,
                }),
                chain: row.chain,
                target: row.target,
                decode_policy: row.decode_policy,
                start_block: row.start_block,
                end_block: row.end_block,
                filter: row.filter,
            };
            (new, current_fingerprint)
        };
        let changed_definition = fingerprint != current_fingerprint;
        let origin = RebuildOrigin {
            definition_fingerprint: fingerprint,
            changed_definition,
            monitor_id: id.get(),
            source_revision: (row.id != id).then_some(row.id.get()),
            generation: row.generation,
            through,
        };
        let mut name = format!("~rebuild-{}-{}-{through}", id.get(), row.generation);
        if let Some(fingerprint) = fingerprint.filter(|_| changed_definition) {
            use std::fmt::Write;
            write!(name, "-{fingerprint:x}")?;
        }
        if let Some(shadow) = self.storage.get_manifest(&name).await? {
            return Ok(shadow.into());
        }
        monitor.end_block = Some(through);
        monitor.definition.published = false;
        monitor.definition.rebuild = Some(origin);
        monitor.definition.manifest = Some(ManifestIdentity {
            fingerprint: alloy::primitives::keccak256(name.as_bytes()),
            name,
        });
        Ok(self.storage.create_monitor(monitor).await?.into())
    }

    pub async fn compare_rebuild(
        &self,
        id: MonitorId,
        revision: MonitorId,
        publish: bool,
        accept_comparison: Option<B256>,
    ) -> anyhow::Result<Comparison> {
        let logical = self.storage.get_monitor(id).await?;
        let shadow = self.storage.get_monitor(revision).await?;
        let published = logical.active_revision;
        let origin = shadow
            .definition
            .as_ref()
            .and_then(|d| d.rebuild)
            .ok_or(RegistryError::Conflict("monitor is not a shadow"))?;
        let source_id = origin.source_revision.map(MonitorId::new).transpose()?.unwrap_or(id);
        anyhow::ensure!(
            origin.monitor_id == id.get()
                && (published.unwrap_or(id) == source_id || published == Some(revision)),
            RegistryError::Conflict("source revision has changed")
        );
        let source =
            if source_id == id { logical } else { self.storage.get_monitor(source_id).await? };
        anyhow::ensure!(
            (source.generation == origin.generation || published == Some(revision))
                && (!source.enabled || source.completed)
                && source.cursor == Some(origin.through),
            RegistryError::Conflict("source monitor changed since rebuild started")
        );
        anyhow::ensure!(
            shadow.cursor_hash.is_some()
                && (if published == Some(revision) {
                    shadow.cursor >= Some(origin.through)
                } else {
                    shadow.completed && shadow.cursor == source.cursor
                }),
            RegistryError::Conflict("shadow has not covered the full source range")
        );
        let anchors_match = shadow.cursor != Some(origin.through)
            || source.cursor_hash.is_none_or(|hash| Some(hash) == shadow.cursor_hash);
        let (counts, original_digest, shadow_digest, rows_match) =
            compare_rows(self.storage.as_ref(), &source, &shadow, origin.through).await?;
        let (old_exceptions, old_hash) =
            exception_digest(self.storage.as_ref(), source.id, origin.through).await?;
        let (new_exceptions, new_hash) =
            exception_digest(self.storage.as_ref(), shadow.id, origin.through).await?;
        let exceptions_match = old_hash == new_hash && old_exceptions == new_exceptions;
        let rejections = crate::exception::compare_rejections(
            self.storage.as_ref(),
            source.id,
            shadow.id,
            origin.through,
        )
        .await?;
        let same = anchors_match && rows_match && exceptions_match && rejections.matches;
        let comparison_id = B256::from(<[u8; 32]>::from(Sha256::digest(serde_json::to_vec(&(
            id.get(),
            revision.get(),
            origin,
            source.cursor_hash,
            original_digest,
            shadow_digest,
            counts,
            old_exceptions,
            new_exceptions,
            old_hash,
            new_hash,
            &rejections,
        ))?)));
        if publish && published != Some(revision) {
            anyhow::ensure!(
                anchors_match
                    && (same
                        || (origin.changed_definition && accept_comparison == Some(comparison_id))),
                RegistryError::Conflict(
                    "rebuild comparison differs; existing revision remains published"
                )
            );
            self.storage.promote_rebuild(id, &source, &shadow).await?;
        }
        Ok(Comparison {
            comparison_id,
            original_id: id.get(),
            shadow_id: revision.get(),
            through: origin.through,
            original_rows: counts[0],
            shadow_rows: counts[1],
            original_digest,
            shadow_digest,
            exceptions_match,
            rejections,
            original_exceptions: old_exceptions,
            shadow_exceptions: new_exceptions,
            matches: same,
            published: published == Some(revision) || publish,
        })
    }
}

async fn compare_rows(
    storage: &dyn Storage,
    source: &MonitorRecord,
    shadow: &MonitorRecord,
    through: u64,
) -> anyhow::Result<([u64; 2], B256, B256, bool)> {
    let mut old = Pages::new(storage, source, through);
    let mut new = Pages::new(storage, shadow, through);
    let mut original_digest = Sha256::new();
    let mut shadow_digest = Sha256::new();
    let mut counts = [0, 0];
    let mut same = true;
    loop {
        let height = old.height().await?.max(new.height().await?);
        let Some(height) = height else { break };
        let old_rows = old.block(height).await?;
        let mut new_rows = new.block(height).await?;
        counts[0] += old_rows.len() as u64;
        counts[1] += new_rows.len() as u64;
        for (position, row) in &old_rows {
            if let Some(observed) = new_rows.get_mut(position) {
                for field in ["block_hash", "transaction_index", "from", "emitter"] {
                    if row.get(field).is_some_and(Value::is_null) {
                        observed[field] = Value::Null;
                    }
                }
                if row.get("block_timestamp").is_none() {
                    observed
                        .as_object_mut()
                        .context("result must be an object")?
                        .remove("block_timestamp");
                }
            }
        }
        hash_rows(&mut original_digest, &old_rows)?;
        hash_rows(&mut shadow_digest, &new_rows)?;
        same &= new_rows == old_rows;
    }
    Ok((
        counts,
        B256::from(<[u8; 32]>::from(original_digest.finalize())),
        B256::from(<[u8; 32]>::from(shadow_digest.finalize())),
        same,
    ))
}

type BlockRows = BTreeMap<(B256, u64), Value>;

fn hash_rows(hash: &mut Sha256, rows: &BlockRows) -> anyhow::Result<()> {
    for row in rows.values() {
        let bytes = serde_json::to_vec(row)?;
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    Ok(())
}

async fn exception_digest(
    storage: &dyn Storage,
    id: MonitorId,
    through: u64,
) -> anyhow::Result<(u64, [u8; 32])> {
    let mut after = String::new();
    let mut hash = Sha256::new();
    let mut total = 0;
    loop {
        let (_, exceptions) = storage.exceptions(id, &after, 200).await?;
        for candidate in &exceptions {
            after = candidate.position();
            if candidate.block_number > through {
                continue;
            }
            let mut json = serde_json::to_value(candidate)?;
            let obj = json.as_object_mut().context("exception must be an object")?;
            obj.remove("monitor_id");
            obj.remove("generation");
            json.sort_all_objects();
            let bytes = serde_json::to_vec(&json)?;
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
            total += 1;
        }
        if exceptions.len() < 200 {
            break;
        }
    }
    Ok((total, hash.finalize().into()))
}

struct Pages<'a> {
    storage: &'a dyn Storage,
    monitor: &'a MonitorRecord,
    query: ResultQuery,
    rows: VecDeque<ResultRecord>,
    exhausted: bool,
}

impl<'a> Pages<'a> {
    fn new(storage: &'a dyn Storage, monitor: &'a MonitorRecord, through: u64) -> Self {
        Self {
            storage,
            monitor,
            query: ResultQuery {
                limit: PageLimit::new(200),
                from_block: monitor.start_block,
                to_block: through,
                after: None,
                filter: None,
                tx_hash: None,
            },
            rows: VecDeque::new(),
            exhausted: false,
        }
    }

    async fn height(&mut self) -> anyhow::Result<Option<u64>> {
        if self.rows.is_empty() && !self.exhausted {
            let mut rows = self.storage.query_results(self.monitor, self.query.clone()).await?;
            let limit = usize::from(self.query.limit.get());
            self.exhausted = rows.len() <= limit;
            rows.truncate(limit);
            self.query.after = rows.last().map(ResultRecord::position).transpose()?;
            self.rows = rows.into();
        }
        self.rows.front().map(|r| r.position().map(|p| p.block_number)).transpose()
    }

    async fn block(&mut self, height: u64) -> anyhow::Result<BlockRows> {
        let mut rows = BlockRows::new();
        let mut bytes = 0usize;
        while self.height().await? == Some(height) {
            let row = self.rows.pop_front().context("missing result row")?;
            let key = match &row {
                ResultRecord::AddressActivity { tx_hash, .. }
                | ResultRecord::Call { tx_hash, .. } => (*tx_hash, 0),
                ResultRecord::Event { tx_hash, log_index, .. } => (*tx_hash, *log_index),
            };
            let encoded = serde_json::to_vec(&row)?;
            bytes = bytes.saturating_add(encoded.len());
            anyhow::ensure!(bytes <= 64 << 20, "rebuild comparison exceeded 64 MiB in one block");
            let mut value: Value = serde_json::from_slice(&encoded)?;
            value.as_object_mut().context("result must be an object")?.remove("generation");
            value.sort_all_objects();
            anyhow::ensure!(
                rows.insert(key, value).is_none(),
                "duplicate result identity in storage"
            );
        }
        Ok(rows)
    }
}

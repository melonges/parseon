use serde::{Deserialize, Serialize};

use crate::abi::{decode_calldata, decode_event};
use crate::filter::{Filter, FilterContext};
use crate::ports::{MonitorRecord, canonical_params};
use crate::{Address, B256, Bytes, Target};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RawCandidate {
    Call { from: Address, to: Address, input: Bytes },
    Event { emitter: Address, log_index: u64, topics: Vec<B256>, data: Bytes },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecodeException {
    pub monitor_id: u64,
    pub generation: i64,
    pub block_number: u64,
    pub block_hash: B256,
    pub transaction_index: u64,
    pub transaction_hash: B256,
    pub decoder_version: String,
    pub reason: String,
    pub raw: RawCandidate,
}

#[derive(Debug, Serialize)]
pub struct ExceptionPage {
    pub unresolved_count: u64,
    pub next: Option<String>,
    pub items: Vec<ExceptionView>,
}

#[derive(Debug, Serialize)]
pub struct ExceptionView {
    pub position: String,
    #[serde(flatten)]
    pub candidate: DecodeException,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay: Option<serde_json::Value>,
}

impl DecodeException {
    #[must_use]
    pub fn position(&self) -> String {
        let log_index = match self.raw {
            RawCandidate::Call { .. } => 0,
            RawCandidate::Event { log_index, .. } => log_index,
        };
        format!("{:016x}-{:016x}-{log_index:016x}", self.block_number, self.transaction_index)
    }

    pub fn replay(&self, monitor: &MonitorRecord) -> anyhow::Result<serde_json::Value> {
        anyhow::ensure!(
            self.monitor_id == monitor.id.get(),
            "exception belongs to a different monitor"
        );
        let filter = monitor
            .filter
            .as_ref()
            .map(|filter| filter.compile(&monitor.target))
            .transpose()?
            .unwrap_or(Filter::All);
        let (schema, values, matched) = match (&self.raw, &monitor.target) {
            (RawCandidate::Call { from, to, input }, Target::Call(target)) => {
                anyhow::ensure!(
                    to == &target.address && input.starts_with(target.selector.as_slice()),
                    "candidate call target changed"
                );
                let params = decode_calldata(&target.inputs, &input[4..])?;
                let matched = filter.evaluate(FilterContext::Call {
                    block_number: self.block_number,
                    tx_hash: self.transaction_hash,
                    from: *from,
                    to: *to,
                    params: &params,
                })?;
                (&target.inputs, params, matched)
            }
            (RawCandidate::Event { emitter, log_index, topics, data }, Target::Event(target)) => {
                anyhow::ensure!(emitter == &target.address, "candidate event target changed");
                let params = decode_event(&target.params, target.topic0, topics, data)?;
                let matched = filter.evaluate(FilterContext::Event {
                    block_number: self.block_number,
                    tx_hash: self.transaction_hash,
                    emitter: *emitter,
                    log_index: *log_index,
                    params: &params,
                })?;
                (&target.params, params, matched)
            }
            _ => anyhow::bail!("candidate kind differs from monitor"),
        };
        Ok(serde_json::json!({ "matched": matched, "params": canonical_params(schema, &values)? }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilterRejection {
    pub monitor_id: u64,
    pub generation: i64,
    pub block_number: u64,
    pub block_hash: B256,
    pub transaction_index: u64,
    pub transaction_hash: B256,
    pub log_index: Option<u64>,
}

impl FilterRejection {
    #[must_use]
    pub fn key(self) -> [u8; 25] {
        let mut bytes = [0; 25];
        bytes[..8].copy_from_slice(&self.block_number.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.transaction_index.to_be_bytes());
        if let Some(log) = self.log_index {
            bytes[16] = 1;
            bytes[17..].copy_from_slice(&log.to_be_bytes());
        }
        bytes
    }

    pub fn from_key(
        monitor_id: u64,
        generation: i64,
        block_hash: B256,
        transaction_hash: B256,
        key: &[u8],
    ) -> anyhow::Result<Self> {
        let key: &[u8; 25] = key.try_into()?;
        let log = u64::from_be_bytes(key[17..].try_into()?);
        let log_index = match key[16] {
            0 if log == 0 => None,
            1 => Some(log),
            _ => anyhow::bail!("invalid rejection position"),
        };
        Ok(Self {
            monitor_id,
            generation,
            block_hash,
            transaction_hash,
            log_index,
            block_number: u64::from_be_bytes(key[..8].try_into()?),
            transaction_index: u64::from_be_bytes(key[8..16].try_into()?),
        })
    }
}

#[derive(Debug, Serialize)]
pub struct RejectionPage {
    pub revision: u64,
    pub next: Option<String>,
    pub items: Vec<FilterRejection>,
}

pub(crate) type DecodedCandidates<T> = (Vec<T>, Vec<DecodeException>, Vec<FilterRejection>);

#[derive(Debug, Serialize)]
pub struct RejectionComparison {
    pub verified_from: Option<u64>,
    pub original_count: u64,
    pub shadow_count: u64,
    pub original_digest: B256,
    pub shadow_digest: B256,
    pub matches: bool,
}

async fn tracked_suffix(
    storage: &dyn crate::ports::Storage,
    monitor: crate::MonitorId,
    through: u64,
) -> anyhow::Result<Option<u64>> {
    let mut after = None;
    let mut from = None;
    loop {
        let spans = storage.coverage(monitor, after, 200).await?;
        if spans.is_empty() {
            return Ok(None);
        }
        for span in spans {
            if span.from_block > through {
                return Ok(None);
            }
            if !span.filter_rejections_tracked {
                from = None;
            } else if from.is_none()
                || after.and_then(|end: u64| end.checked_add(1)) != Some(span.from_block)
            {
                from = Some(span.from_block);
            }
            if span.through_block >= through {
                return Ok(from);
            }
            after = Some(span.through_block);
        }
    }
}

async fn rejection_digest(
    storage: &dyn crate::ports::Storage,
    monitor: crate::MonitorId,
    from: Option<u64>,
    through: u64,
) -> anyhow::Result<(u64, B256)> {
    use sha2::{Digest, Sha256};
    let mut count = 0;
    let mut hash = Sha256::new();
    if let Some(from) = from {
        let mut after = from.checked_sub(1).map(|height| {
            let mut last = [u8::MAX; 25];
            last[..8].copy_from_slice(&height.to_be_bytes());
            last
        });
        loop {
            let rows = storage.rejections(monitor, after, 200).await?;
            for row in rows.iter().take_while(|r| r.block_number <= through) {
                after = Some(row.key());
                hash.update(row.key());
                hash.update(row.block_hash);
                hash.update(row.transaction_hash);
                count += 1;
            }
            if rows.len() < 200 || rows.last().is_some_and(|row| row.block_number > through) {
                break;
            }
        }
    }
    Ok((count, B256::from(<[u8; 32]>::from(hash.finalize()))))
}

pub async fn compare_rejections(
    storage: &dyn crate::ports::Storage,
    source: crate::MonitorId,
    shadow: crate::MonitorId,
    through: u64,
) -> anyhow::Result<RejectionComparison> {
    let verified_from = tracked_suffix(storage, source, through).await?;
    let shadow_from = tracked_suffix(storage, shadow, through).await?;
    let (original_count, original_digest) =
        rejection_digest(storage, source, verified_from, through).await?;
    let (shadow_count, shadow_digest) =
        rejection_digest(storage, shadow, verified_from, through).await?;
    let covered = verified_from.is_none_or(|first| shadow_from.is_some_and(|start| start <= first));
    Ok(RejectionComparison {
        verified_from,
        original_count,
        shadow_count,
        original_digest,
        shadow_digest,
        matches: covered && original_count == shadow_count && original_digest == shadow_digest,
    })
}

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::ports::{BlockCommit, MonitorRecord};
use crate::{Address, B256, BlockNumber, ChainId, DecodedResult, MonitorId, Target, TxHash, Url};

pub trait Sink: Send + Sync {
    fn notify(&self);
}

#[derive(Debug, thiserror::Error)]
#[error("webhook retention limit reached for monitor {monitor_id} at block {block_number}")]
pub struct RetentionExceeded {
    pub block_number: BlockNumber,
    pub monitor_id: crate::MonitorId,
}

#[derive(Default)]
pub struct NoopSink;

impl Sink for NoopSink {
    fn notify(&self) {}
}

#[derive(Clone, Copy)]
pub struct OutboxConfig {
    pub destination: B256,
    pub max_pending_bytes: i64,
}

impl OutboxConfig {
    pub fn new(url: &Url, max_pending_bytes: i64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            matches!(url.scheme(), "http" | "https"),
            "webhook URL must use HTTP or HTTPS"
        );
        anyhow::ensure!(max_pending_bytes > 0, "webhook retention limit must be positive");
        Ok(Self { destination: alloy::primitives::keccak256(url.as_str()), max_pending_bytes })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkBatch {
    pub chain_id: ChainId,
    pub monitor_id: u64,
    pub generation: i64,
    pub block_number: BlockNumber,
    pub block_hash: B256,
    #[serde(flatten)]
    content: SinkContent,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum SinkContent {
    RevisionChanged {
        previous_revision_id: u64,
        revision_id: u64,
    },
    Apply {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        revision_id: Option<u64>,
        results: Vec<SinkResult>,
    },
}

impl SinkContent {
    const fn operation(&self) -> &'static str {
        match self {
            Self::RevisionChanged { .. } => "revision_changed",
            Self::Apply { .. } => "apply",
        }
    }
}

impl SinkBatch {
    pub fn revision_changed(
        logical_id: MonitorId,
        source: &MonitorRecord,
        shadow: &MonitorRecord,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            chain_id: shadow.chain.id,
            monitor_id: logical_id.get(),
            generation: shadow.generation,
            block_number: shadow
                .cursor
                .ok_or_else(|| anyhow::anyhow!("revision has no publication height"))?,
            block_hash: shadow
                .cursor_hash
                .ok_or_else(|| anyhow::anyhow!("revision has no publication hash"))?,
            content: SinkContent::RevisionChanged {
                previous_revision_id: source.id.get(),
                revision_id: shadow.id.get(),
            },
        })
    }

    pub fn from_commit(commit: &BlockCommit) -> anyhow::Result<Vec<Self>> {
        let monitors = commit.monitors.iter().map(|m| (m.id, m)).collect::<HashMap<_, _>>();
        let mut batches = BTreeMap::new();
        for row in &commit.results {
            let (id, number, hash) = match row {
                DecodedResult::AddressActivity(a) => (a.monitor_id, a.block_number, a.block_hash),
                DecodedResult::Call(c) => (c.monitor_id, c.block_number, c.block_hash),
                DecodedResult::Event(e) => (e.monitor_id, e.block_number, e.block_hash),
            };
            let monitor =
                monitors.get(&id).ok_or_else(|| anyhow::anyhow!("unknown result monitor"))?;
            let Some(subscription) = monitor.delivery.subscription(id) else { continue };
            let value = match (row, monitor.target.as_ref()) {
                (DecodedResult::AddressActivity(a), Target::AddressActivity(_)) => {
                    SinkResult::AddressActivity {
                        tx_hash: a.transaction_hash,
                        transaction_index: a.transaction_index,
                        activity: a.activity.clone(),
                    }
                }
                (DecodedResult::Call(c), Target::Call(target)) => SinkResult::Call {
                    tx_hash: c.transaction_hash,
                    transaction_index: c.transaction_index,
                    from: c.from,
                    to: c.to,
                    params: super::canonical_params(&target.inputs, &c.params)?,
                },
                (DecodedResult::Event(e), Target::Event(target)) => SinkResult::Event {
                    tx_hash: e.transaction_hash,
                    transaction_index: e.transaction_index,
                    emitter: target.address,
                    log_index: e.log_index,
                    params: super::canonical_params(&target.params, &e.params)?,
                },
                _ => anyhow::bail!("result kind disagrees with monitor"),
            };
            let (block_hash, _, _, results) = batches
                .entry((id, number))
                .or_insert_with(|| (hash, subscription, monitor.generation, Vec::new()));
            anyhow::ensure!(*block_hash == hash, "results from different branches");
            results.push(value);
        }
        Ok(batches
            .into_iter()
            .map(|((id, block_number), (block_hash, subscription, generation, results))| Self {
                chain_id: commit.chain.id,
                monitor_id: subscription.get(),
                generation,
                block_number,
                block_hash,
                content: SinkContent::Apply { revision_id: Some(id.get()), results },
            })
            .collect())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SinkResult {
    AddressActivity {
        tx_hash: TxHash,
        transaction_index: u64,
        #[serde(flatten)]
        activity: crate::activity::AddressActivity,
    },
    Call {
        tx_hash: TxHash,
        transaction_index: u64,
        from: Address,
        to: Address,
        params: serde_json::Value,
    },
    Event {
        tx_hash: TxHash,
        transaction_index: u64,
        emitter: Address,
        log_index: u64,
        params: serde_json::Value,
    },
}

#[derive(Debug, Clone)]
pub struct Delivery {
    pub subscription: String,
    pub sequence: i64,
    pub lease: i64,
    pub attempts: i32,
    pub payload: SinkBatch,
}

impl Delivery {
    #[must_use]
    pub fn envelope(&self) -> serde_json::Value {
        #[derive(Serialize)]
        struct Envelope<'a> {
            version: u8,
            operation: &'static str,
            delivery_id: String,
            sequence: i64,
            #[serde(flatten)]
            payload: &'a SinkBatch,
        }

        serde_json::json!(Envelope {
            version: 2,
            operation: self.payload.content.operation(),
            delivery_id: format!("{}/{}", self.subscription, self.sequence),
            sequence: self.sequence,
            payload: &self.payload,
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub enum DeliveryOutcome {
    Acknowledged,
    Retry { delay_seconds: i32 },
    Dead { status: u16 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetter {
    pub http_status: Option<i32>,
    pub subscription: String,
    pub sequence: i64,
    pub attempts: i32,
    pub payload: SinkBatch,
}

#[derive(Debug, Default, Serialize)]
pub struct OutboxStatus {
    pub pending_deliveries: i64,
    pub pending_bytes: i64,
    pub blocked_subscriptions: i64,
    pub oldest_enqueued_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[async_trait]
pub trait Outbox: Send + Sync {
    async fn status(&self, destination: B256) -> anyhow::Result<OutboxStatus>;
    async fn claim(&self, destination: B256) -> anyhow::Result<Option<Delivery>>;
    async fn finish(&self, job: &Delivery, outcome: DeliveryOutcome) -> anyhow::Result<()>;
    async fn dead_letters(&self, destination: B256, after: &str)
    -> anyhow::Result<Vec<DeadLetter>>;
    async fn redrive(
        &self,
        destination: B256,
        subscription: &str,
        sequence: i64,
    ) -> anyhow::Result<bool>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_apply_jobs_keep_their_envelope() {
        let payload = serde_json::json!({
            "chain_id": 1,
            "monitor_id": 7,
            "generation": 2,
            "block_number": 10,
            "block_hash": B256::ZERO,
            "results": []
        });
        let job = Delivery {
            subscription: "chain-monitor".to_owned(),
            sequence: 3,
            lease: 1,
            attempts: 1,
            payload: serde_json::from_value(payload.clone()).unwrap(),
        };
        let mut expected = payload;
        expected["version"] = serde_json::json!(2);
        expected["delivery_id"] = serde_json::json!("chain-monitor/3");
        expected["sequence"] = serde_json::json!(3);
        expected["operation"] = serde_json::json!("apply");
        assert_eq!(job.envelope(), expected);
    }

    #[test]
    fn revision_change_payload_round_trips_without_apply_results() {
        let payload = SinkBatch {
            chain_id: 1,
            monitor_id: 7,
            generation: 1,
            block_number: 4,
            block_hash: B256::with_last_byte(4),
            content: SinkContent::RevisionChanged { previous_revision_id: 7, revision_id: 8 },
        };
        let job = Delivery {
            subscription: "chain-monitor".to_owned(),
            sequence: 5,
            lease: 1,
            attempts: 1,
            payload: serde_json::from_str(&serde_json::to_string(&payload).unwrap()).unwrap(),
        };
        assert_eq!(
            job.envelope(),
            serde_json::json!({
                "version": 2,
                "operation": "revision_changed",
                "delivery_id": "chain-monitor/5",
                "sequence": 5,
                "chain_id": 1,
                "monitor_id": 7,
                "previous_revision_id": 7,
                "revision_id": 8,
                "generation": 1,
                "block_number": 4,
                "block_hash": B256::with_last_byte(4)
            })
        );
    }
}

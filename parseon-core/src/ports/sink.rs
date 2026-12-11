use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::ports::BlockCommit;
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
    pub results: Vec<SinkResult>,
}

impl SinkBatch {
    pub fn from_commit(commit: &BlockCommit) -> anyhow::Result<Vec<Self>> {
        let monitors = commit.monitors.iter().map(|m| (m.id, m)).collect::<HashMap<_, _>>();
        let mut batches = BTreeMap::<(MonitorId, BlockNumber), Self>::new();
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
            let batch = batches.entry((id, number)).or_insert_with(|| Self {
                chain_id: commit.chain.id,
                monitor_id: subscription.get(),
                generation: monitor.generation,
                block_number: number,
                block_hash: hash,
                results: Vec::new(),
            });
            anyhow::ensure!(batch.block_hash == hash, "results from different branches");
            batch.results.push(value);
        }
        Ok(batches.into_values().collect())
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
        serde_json::json!({
            "version": 2, "operation": "apply", "delivery_id": format!("{}/{}", self.subscription, self.sequence),
            "sequence": self.sequence, "chain_id": self.payload.chain_id, "monitor_id": self.payload.monitor_id,
            "generation": self.payload.generation, "block_number": self.payload.block_number,
            "block_hash": self.payload.block_hash, "results": self.payload.results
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

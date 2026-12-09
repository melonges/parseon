use std::collections::BTreeMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use parking_lot::RwLock;

use crate::{BlockNumber, ChainId};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
    Starting,
    Running,
    Degraded,
    Disabled,
}

#[derive(Debug, Clone)]
pub struct ChainStatusSnapshot {
    pub chain_id: ChainId,
    pub enabled: bool,
    pub finalized_head: Option<BlockNumber>,
    pub worker_state: WorkerState,
    pub last_successful_poll_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ChainStatus {
    inner: Arc<ArcSwap<ChainStatusSnapshot>>,
}

impl ChainStatus {
    #[must_use]
    pub fn starting(chain_id: ChainId, finalized_head: Option<BlockNumber>) -> Self {
        Self::new(ChainStatusSnapshot {
            chain_id,
            enabled: true,
            finalized_head,
            worker_state: WorkerState::Starting,
            last_successful_poll_at: None,
            last_error: None,
        })
    }

    #[cfg(test)]
    #[must_use]
    pub fn running(chain_id: ChainId, finalized_head: BlockNumber) -> Self {
        Self::new(ChainStatusSnapshot {
            chain_id,
            enabled: true,
            finalized_head: Some(finalized_head),
            worker_state: WorkerState::Running,
            last_successful_poll_at: Some(Utc::now()),
            last_error: None,
        })
    }

    #[must_use]
    pub fn disabled(chain_id: ChainId) -> Self {
        Self::new(ChainStatusSnapshot {
            chain_id,
            enabled: false,
            finalized_head: None,
            worker_state: WorkerState::Disabled,
            last_successful_poll_at: None,
            last_error: None,
        })
    }

    pub fn degraded(chain_id: ChainId, message: impl Into<String>) -> Self {
        Self::new(ChainStatusSnapshot {
            chain_id,
            enabled: true,
            finalized_head: None,
            worker_state: WorkerState::Degraded,
            last_successful_poll_at: None,
            last_error: Some(message.into()),
        })
    }

    fn new(snapshot: ChainStatusSnapshot) -> Self {
        Self { inner: Arc::new(ArcSwap::from_pointee(snapshot)) }
    }

    pub fn record_success(&self, finalized_head: BlockNumber) {
        let prev = self.inner.load();
        let next = ChainStatusSnapshot {
            chain_id: prev.chain_id,
            enabled: prev.enabled,
            finalized_head: Some(finalized_head),
            worker_state: WorkerState::Running,
            last_successful_poll_at: Some(Utc::now()),
            last_error: None,
        };
        self.inner.store(Arc::new(next));
    }

    #[expect(
        clippy::must_use_candidate,
        reason = "Callers can record a status error without logging its message"
    )]
    pub fn record_error(&self, error: &anyhow::Error) -> String {
        let message = safe_error_message(error);
        let prev = self.inner.load();
        let next = ChainStatusSnapshot {
            chain_id: prev.chain_id,
            enabled: prev.enabled,
            finalized_head: prev.finalized_head,
            worker_state: WorkerState::Degraded,
            last_successful_poll_at: prev.last_successful_poll_at,
            last_error: Some(message.clone()),
        };
        self.inner.store(Arc::new(next));
        message
    }

    #[must_use]
    pub fn snapshot(&self) -> ChainStatusSnapshot {
        (**self.inner.load()).clone()
    }
}

#[derive(Debug, Clone, Default)]
pub struct RuntimeStatus {
    inner: Arc<RwLock<BTreeMap<ChainId, ChainStatus>>>,
}

impl RuntimeStatus {
    pub fn replace(&self, status: ChainStatus) {
        self.inner.write().insert(status.snapshot().chain_id, status);
    }

    pub fn remove(&self, chain_id: ChainId) {
        self.inner.write().remove(&chain_id);
    }

    pub fn snapshot(&self) -> Vec<ChainStatusSnapshot> {
        self.inner.read().values().map(ChainStatus::snapshot).collect()
    }
}

fn safe_error_message(error: &anyhow::Error) -> String {
    if error
        .chain()
        .any(|cause| cause.downcast_ref::<crate::ports::BlockSourceRequestError>().is_some())
    {
        "block source request failed".to_string()
    } else {
        format!("{error:#}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshots_are_sorted_and_isolated_by_chain() {
        let statuses = RuntimeStatus::default();
        statuses.replace(ChainStatus::disabled(10));
        statuses.replace(ChainStatus::running(1, 100));

        let snapshot = statuses.snapshot();
        assert_eq!(snapshot.len(), 2);
        assert_eq!(snapshot[0].chain_id, 1);
        assert_eq!(snapshot[1].chain_id, 10);
        assert_eq!(snapshot[1].worker_state, WorkerState::Disabled);
    }

    #[test]
    fn records_worker_transitions() {
        let status = ChainStatus::starting(1, Some(9));
        status.record_success(10);
        assert_eq!(status.snapshot().worker_state, WorkerState::Running);

        status.record_error(&anyhow::anyhow!("boom"));
        let snapshot = status.snapshot();
        assert_eq!(snapshot.finalized_head, Some(10));
        assert_eq!(snapshot.worker_state, WorkerState::Degraded);
        assert_eq!(snapshot.last_error.as_deref(), Some("boom"));
    }

    #[test]
    fn hides_block_source_error_details() {
        let status = ChainStatus::starting(1, None);
        let error = anyhow::Error::new(crate::ports::BlockSourceRequestError::new(
            anyhow::anyhow!("secret endpoint failed"),
        ));

        assert_eq!(status.record_error(&error), "block source request failed");
        assert_eq!(status.snapshot().last_error.as_deref(), Some("block source request failed"));
    }
}

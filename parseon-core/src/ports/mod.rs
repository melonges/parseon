pub mod cache;
pub mod sink;
pub mod source;
pub mod storage;
pub mod telemetry;

pub use cache::{BlockCache, BlockCacheFactory};
pub use sink::{NoopSink, Sink, SinkBatch, SinkResult};
pub use source::{
    BlockRange, BlockSource, BlockSourceFactory, BlockSourceRequestError, InFlightGuard, LogQuery,
    LogTarget,
};
pub use storage::{
    BlockCommit, ChainRecord, ChainRepository, ChainUpdate, DeletionImpact, DeletionTarget,
    IndexStorage, MonitorKind, MonitorRecord, MonitorRepository, NewChain, NewMonitor,
    RegisteredChain, ResultRecord, ResultRepository, SuspensionFence, canonical_params,
};
pub use telemetry::{NoopTelemetry, Telemetry};

pub trait Storage:
    IndexStorage + ChainRepository + MonitorRepository + ResultRepository + Send + Sync
{
}

impl<T> Storage for T where
    T: IndexStorage + ChainRepository + MonitorRepository + ResultRepository + Send + Sync
{
}

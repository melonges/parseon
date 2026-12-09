use std::sync::Arc;

use crate::{BlockNumber, Chain, SourceBlock};

pub trait BlockCache: Send + Sync {
    fn get(&self, chain: Chain, block_number: BlockNumber) -> Option<Arc<SourceBlock>>;
    fn put(&self, chain: Chain, block: Arc<SourceBlock>);
    fn evict_before(&self, chain: Chain, block_number: BlockNumber);
}

pub trait BlockCacheFactory: Send + Sync {
    fn create(&self) -> Arc<dyn BlockCache>;
}

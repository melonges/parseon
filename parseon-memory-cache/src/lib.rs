use std::mem::size_of;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::Mutex;
use parseon_core::ports::{BlockCache, BlockCacheFactory};
use parseon_core::{BlockNumber, BlockRef, BlockTransaction, Chain, SourceBlock};

struct Entries {
    blocks: LruCache<BlockRef, (Arc<SourceBlock>, usize)>,
    bytes: usize,
}

pub struct MemoryBlockCache {
    entries: Mutex<Entries>,
    capacity: usize,
    byte_limit: usize,
}

fn estimated_bytes(block: &SourceBlock) -> usize {
    let base = size_of::<BlockRef>() + size_of::<SourceBlock>() + size_of::<Arc<SourceBlock>>();
    block.transactions.iter().fold(
        base.saturating_add(
            block.transactions.capacity().saturating_mul(size_of::<BlockTransaction>()),
        ),
        |bytes, transaction| bytes.saturating_add(transaction.input.len()),
    )
}

impl MemoryBlockCache {
    #[must_use]
    pub fn new(capacity: usize, byte_limit: usize) -> Self {
        Self {
            entries: Mutex::new(Entries { blocks: LruCache::unbounded(), bytes: 0 }),
            capacity,
            byte_limit,
        }
    }
}

impl BlockCache for MemoryBlockCache {
    fn get(&self, block: BlockRef) -> Option<Arc<SourceBlock>> {
        self.entries.lock().blocks.get(&block).map(|(value, _)| value.clone())
    }

    fn put(&self, chain: Chain, block: Arc<SourceBlock>) {
        let bytes = estimated_bytes(&block);
        if self.capacity == 0 || bytes > self.byte_limit {
            return;
        }
        let key = block.block_ref(chain);
        let mut entries = self.entries.lock();
        if let Some((_, previous)) = entries.blocks.pop(&key) {
            entries.bytes -= previous;
        }
        while entries.blocks.len() >= self.capacity || entries.bytes > self.byte_limit - bytes {
            let Some((_, (_, evicted))) = entries.blocks.pop_lru() else { break };
            entries.bytes -= evicted;
        }
        entries.bytes += bytes;
        entries.blocks.put(key, (block, bytes));
    }

    fn evict_before(&self, chain: Chain, block_number: BlockNumber) {
        let mut entries = self.entries.lock();
        let expired: Vec<_> = entries
            .blocks
            .iter()
            .map(|(key, _)| *key)
            .filter(|key| key.chain == chain && key.number < block_number)
            .collect();
        for key in expired {
            if let Some((_, bytes)) = entries.blocks.pop(&key) {
                entries.bytes -= bytes;
            }
        }
    }
}

pub struct MemoryBlockCacheFactory {
    capacity: usize,
    byte_limit: usize,
}

impl MemoryBlockCacheFactory {
    #[must_use]
    pub fn new(capacity: usize, byte_limit: usize) -> Self {
        Self { capacity, byte_limit }
    }
}

impl BlockCacheFactory for MemoryBlockCacheFactory {
    fn create(&self) -> Arc<dyn BlockCache> {
        Arc::new(MemoryBlockCache::new(self.capacity, self.byte_limit))
    }
}

#[cfg(test)]
mod tests {
    use parseon_core::B256;
    use std::thread;

    use super::*;

    fn block(number: BlockNumber) -> Arc<SourceBlock> {
        Arc::new(SourceBlock {
            transaction_count: 0,
            hash: B256::ZERO,
            parent_hash: B256::ZERO,
            number,
            timestamp: number,
            transactions: Vec::new(),
        })
    }

    #[test]
    fn returns_the_cached_block_allocation() {
        let cache = MemoryBlockCache::new(1, usize::MAX);
        let chain = Chain::new(1);
        let block = block(10);

        cache.put(chain, block.clone());
        let cached = cache.get(block.block_ref(chain)).unwrap();

        assert!(Arc::ptr_eq(&block, &cached));
    }

    #[test]
    fn rejects_a_cached_block_from_another_finalized_branch() {
        let cache = MemoryBlockCache::new(2, usize::MAX);
        let chain = Chain::new(1);
        let saved = block(10);
        let different = BlockRef { hash: B256::repeat_byte(42), ..saved.block_ref(chain) };
        cache.put(chain, saved);
        assert!(cache.get(different).is_none());
    }

    #[test]
    fn keys_and_evicts_by_chain() {
        let cache = MemoryBlockCache::new(4, usize::MAX);
        let second_chain = Chain::new(2);
        let mainnet = Chain::new(1);
        cache.put(second_chain, block(10));
        cache.put(second_chain, block(11));
        cache.put(mainnet, block(10));
        cache.evict_before(second_chain, 11);
        assert!(cache.get(block(10).block_ref(second_chain)).is_none());
        assert!(cache.get(block(11).block_ref(second_chain)).is_some());
        assert!(cache.get(block(10).block_ref(mainnet)).is_some());
    }

    #[test]
    fn enforces_the_byte_budget_across_replacements_and_evictions() {
        let chain = Chain::new(1);
        let first = block(10);
        let second = block(11);
        let bytes = estimated_bytes(&first);
        let cache = MemoryBlockCache::new(10, bytes);
        cache.put(chain, first.clone());
        cache.put(chain, first.clone());
        cache.put(chain, second.clone());
        assert!(cache.get(first.block_ref(chain)).is_none());
        assert!(cache.get(second.block_ref(chain)).is_some());
        let tiny = MemoryBlockCache::new(10, bytes - 1);
        tiny.put(chain, first.clone());
        assert!(tiny.get(first.block_ref(chain)).is_none());
    }

    #[test]
    fn accepts_parallel_writes() {
        const THREADS: u64 = 8;
        const BLOCKS_PER_THREAD: u64 = 32;

        let cache = Arc::new(MemoryBlockCache::new(
            usize::try_from(THREADS * BLOCKS_PER_THREAD).unwrap(),
            usize::MAX,
        ));
        let chain = Chain::new(1);
        let handles = (0..THREADS)
            .map(|thread_id| {
                let cache = cache.clone();
                thread::spawn(move || {
                    let start = thread_id * BLOCKS_PER_THREAD;
                    for block_number in start..start + BLOCKS_PER_THREAD {
                        cache.put(chain, block(block_number));
                    }
                })
            })
            .collect::<Vec<_>>();

        for handle in handles {
            handle.join().unwrap();
        }
        for block_number in 0..THREADS * BLOCKS_PER_THREAD {
            assert!(cache.get(block(block_number).block_ref(chain)).is_some());
        }
    }

    #[test]
    fn zero_capacity_disables_caching() {
        let cache = MemoryBlockCacheFactory::new(0, usize::MAX).create();
        let chain = Chain::new(1);
        cache.put(chain, block(10));
        assert!(cache.get(block(10).block_ref(chain)).is_none());
        cache.evict_before(chain, 11);
    }
}

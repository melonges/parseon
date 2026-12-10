use std::time::Duration;

#[derive(Clone, Copy)]
pub(crate) enum Receipts {
    Targeted,
    WholeBlock,
}

#[derive(Default)]
pub(crate) struct ReceiptCosts {
    targeted_nanos: Option<u128>,
    block_nanos: Option<u128>,
    selections: u64,
}

pub(crate) struct ReceiptWork {
    targeted: usize,
    block: usize,
}

impl ReceiptWork {
    pub(crate) fn new(total: usize, matched: usize, batch: usize, batches_supported: bool) -> Self {
        let requests = if batches_supported { matched.div_ceil(batch) } else { matched };
        Self {
            targeted: matched.saturating_add(requests.saturating_mul(batch)),
            block: total.saturating_add(batch),
        }
    }

    fn units(&self, strategy: Receipts) -> usize {
        match strategy {
            Receipts::Targeted => self.targeted,
            Receipts::WholeBlock => self.block,
        }
    }
}

impl ReceiptCosts {
    pub(crate) fn prefer_block(&mut self, work: &ReceiptWork) -> bool {
        self.selections = self.selections.wrapping_add(1);
        let targeted_rate = self.targeted_nanos.or(self.block_nanos).unwrap_or(1);
        let block_rate = self.block_nanos.or(self.targeted_nanos).unwrap_or(1);
        let block = block_rate.saturating_mul(work.block as u128)
            < targeted_rate.saturating_mul(work.targeted as u128);
        if self.selections.is_multiple_of(32) && work.block <= work.targeted.saturating_mul(2) {
            !block
        } else {
            block
        }
    }

    pub(crate) fn observe(&mut self, strategy: Receipts, work: &ReceiptWork, elapsed: Duration) {
        let sample = (elapsed.as_nanos() / work.units(strategy).max(1) as u128).max(1);
        let rate = match strategy {
            Receipts::Targeted => &mut self.targeted_nanos,
            Receipts::WholeBlock => &mut self.block_nanos,
        };
        *rate = Some(rate.map_or(sample, |old| (old * 7 + sample) / 8));
    }
}

const WIDTH_CEILING: u64 = 65_536;

pub(crate) struct LogWidth {
    pub(crate) limit: u64,
    sparse_reads: u8,
}

impl Default for LogWidth {
    fn default() -> Self {
        Self { limit: WIDTH_CEILING, sparse_reads: 0 }
    }
}

impl LogWidth {
    pub(crate) fn shrink(&mut self, limit: u64) {
        self.limit = self.limit.min(limit.max(1));
        self.sparse_reads = 0;
    }

    pub(crate) fn success(&mut self, span: u64, bytes: usize, elapsed: Duration) {
        if bytes > 2 << 20 || elapsed >= Duration::from_secs(4) {
            self.shrink(span / 2);
        } else if span == self.limit && bytes <= 64 << 10 && elapsed <= Duration::from_secs(1) {
            self.sparse_reads += 1;
            if self.sparse_reads == 8 {
                self.limit = self.limit.saturating_add(self.limit.div_ceil(4)).min(WIDTH_CEILING);
                self.sparse_reads = 0;
            }
        } else if span >= self.limit || bytes > 64 << 10 || elapsed > Duration::from_secs(1) {
            self.sparse_reads = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn predicts_receipt_strategy_from_density_observed_cost_and_available_batching() {
        let mut costs = ReceiptCosts::default();
        let dense = ReceiptWork::new(100, 88, 20, true);
        let sparse = ReceiptWork::new(1000, 25, 20, true);
        assert!(costs.prefer_block(&dense));
        assert!(!costs.prefer_block(&sparse));
        assert!(!costs.prefer_block(&ReceiptWork::new(80, 10, 20, true)));
        assert!(costs.prefer_block(&ReceiptWork::new(80, 10, 20, false)));
        costs.observe(Receipts::Targeted, &dense, Duration::from_millis(20));
        costs.observe(Receipts::WholeBlock, &dense, Duration::from_millis(400));
        assert!(!costs.prefer_block(&dense));
        assert!((0..32).any(|_| costs.prefer_block(&dense)));
    }

    #[test]
    fn sparse_successes_gradually_regrow_the_learned_width_and_density_resets_the_streak() {
        let mut width = LogWidth::default();
        width.shrink(8);
        for _ in 0..7 {
            width.success(8, 0, Duration::ZERO);
        }
        assert_eq!(width.limit, 8);
        width.success(8, 80_000, Duration::ZERO);
        width.success(8, 0, Duration::ZERO);
        assert_eq!(width.limit, 8);
        for _ in 0..7 {
            width.success(8, 0, Duration::ZERO);
        }
        assert_eq!(width.limit, 10);
        width.success(10, 3 << 20, Duration::ZERO);
        assert_eq!(width.limit, 5);
        for _ in 0..1000 {
            width.success(width.limit, 0, Duration::ZERO);
        }
        assert_eq!(width.limit, WIDTH_CEILING);
    }
}

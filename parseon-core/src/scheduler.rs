use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use super::BlockNumber;
use super::monitor::Monitor;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SpanPlan {
    pub(crate) from: BlockNumber,
    pub(crate) to: BlockNumber,
    pub(crate) monitor_indices: Vec<usize>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BlockPlan {
    pub(crate) block_number: BlockNumber,
    pub(crate) monitor_indices: Arc<[usize]>,
}

pub(crate) fn plan_spans(
    monitors: &[Arc<Monitor>],
    finalized_head: BlockNumber,
    batch_size: NonZeroU64,
) -> impl Iterator<Item = SpanPlan> {
    let mut ranges: Vec<_> = monitors
        .iter()
        .enumerate()
        .filter_map(|(index, monitor)| {
            let from = monitor.next_block();
            let to = monitor
                .end_block
                .unwrap_or(finalized_head)
                .min(finalized_head)
                .min(from.saturating_add(batch_size.get() - 1));
            (from <= to && monitor.needs_block(from)).then_some((from, to, index))
        })
        .collect();
    ranges.sort_unstable();
    let mut components: Vec<Vec<(u128, bool, usize)>> = Vec::new();
    let mut last_end = None;
    for (from, to, index) in ranges {
        if last_end.is_none_or(|end| from > end) {
            components.push(Vec::new());
        }
        let changes = components.last_mut().expect("each range belongs to a component");
        changes.push((u128::from(from), true, index));
        changes.push((u128::from(to) + 1, false, index));
        last_end = Some(last_end.unwrap_or(0).max(to));
    }
    components.into_iter().rev().flat_map(|mut changes| {
        changes.sort_unstable();
        let mut changes = changes.into_iter().peekable();
        let mut members = BTreeSet::new();
        std::iter::from_fn(move || {
            let from = changes.peek()?.0;
            while let Some((_, enter, index)) = changes.next_if(|change| change.0 == from) {
                if enter {
                    members.insert(index);
                } else {
                    members.remove(&index);
                }
            }
            let to = changes.peek()?.0 - 1;
            Some(SpanPlan {
                from: u64::try_from(from).expect("range start is a block number"),
                to: u64::try_from(to).expect("inclusive end is a block number"),
                monitor_indices: members.iter().copied().collect(),
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use alloy::primitives::Address;

    use super::*;
    use crate::filter::Filter;
    use crate::monitor::Monitor;
    use crate::{CallTarget, Cursor, Target};

    fn monitor(id: u64, start: u64, cursor: Option<u64>, end: Option<u64>) -> Monitor {
        Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: crate::MonitorId::new(id).unwrap(),
            chain: crate::Chain::new(1),
            target: Target::Call(CallTarget {
                address: Address::ZERO,
                selector: [0; 4].into(),
                inputs: Vec::new(),
            })
            .into(),
            start_block: start,
            end_block: end,
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(cursor),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        }
    }

    #[test]
    fn deduplicates_and_bounds_ranges() {
        let first = Arc::new(monitor(1, 10, None, None));
        let second = Arc::new(monitor(2, 11, None, Some(12)));
        assert_eq!(
            plan_spans(&[first, second], 20, NonZeroU64::new(3).unwrap()).collect::<Vec<_>>(),
            vec![
                SpanPlan { from: 10, to: 10, monitor_indices: vec![0] },
                SpanPlan { from: 11, to: 12, monitor_indices: vec![0, 1] },
            ]
        );
    }

    #[test]
    fn skips_ranges_beyond_head() {
        let monitor = Arc::new(monitor(1, 20, None, None));
        assert!(plan_spans(&[monitor], 19, NonZeroU64::new(10).unwrap()).next().is_none());
    }

    #[test]
    fn stops_at_finalized_head() {
        let monitor = Arc::new(monitor(1, 10, None, Some(30)));
        assert_eq!(
            plan_spans(&[monitor], 12, NonZeroU64::new(10).unwrap()).collect::<Vec<_>>(),
            vec![SpanPlan { from: 10, to: 12, monitor_indices: vec![0] },]
        );
    }
    #[test]
    fn ten_thousand_overlapping_ranges_share_one_span() {
        let monitors = (1..=10_000)
            .map(|id| Arc::new(monitor(id, 1, None, Some(100_000))))
            .collect::<Vec<_>>();
        let mut spans = plan_spans(&monitors, 100_000, NonZeroU64::new(100_000).unwrap());
        let shared = spans.next().unwrap();
        assert_eq!((shared.from, shared.to, shared.monitor_indices.len()), (1, 100_000, 10_000));
        assert!(spans.next().is_none());
    }

    #[test]
    fn ten_thousand_disjoint_ranges_each_plan_one_span() {
        let monitors = (1..=10_000)
            .map(|id| {
                let from = (id - 1) * 100_000 + 1;
                Arc::new(monitor(id, from, None, Some(from + 99_999)))
            })
            .collect::<Vec<_>>();
        let spans = plan_spans(&monitors, 1_000_000_000, NonZeroU64::new(100_000).unwrap());
        assert_eq!(
            spans
                .map(|span| {
                    assert_eq!(span.monitor_indices.len(), 1);
                    span.to - span.from + 1
                })
                .sum::<u64>(),
            1_000_000_000
        );
    }
}

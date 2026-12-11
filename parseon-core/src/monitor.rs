use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use super::filter::Filter;
use super::{BlockNumber, Chain, Cursor, MonitorId, Target};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecodePolicy {
    #[default]
    Strict,
    Quarantine,
}

impl DecodePolicy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Quarantine => "quarantine",
        }
    }
}

impl std::str::FromStr for DecodePolicy {
    type Err = anyhow::Error;
    fn from_str(value: &str) -> anyhow::Result<Self> {
        match value {
            "strict" => Ok(Self::Strict),
            "quarantine" => Ok(Self::Quarantine),
            _ => anyhow::bail!("unknown decode policy"),
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct ActivationPosition {
    pub block_number: BlockNumber,
    pub transaction_index: u64,
    pub log_index: Option<u64>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activation {
    pub from: Option<ActivationPosition>,
    pub until: Option<ActivationPosition>,
}

impl Activation {
    #[must_use]
    pub fn contains(self, position: ActivationPosition) -> bool {
        self.from.is_none_or(|from| position >= from)
            && self.until.is_none_or(|until| position < until)
    }

    pub fn validate(self, target: &Target) -> Result<(), &'static str> {
        if self.from.zip(self.until).is_some_and(|(from, until)| from >= until) {
            return Err("activation.from must precede activation.until");
        }
        if !matches!(target, Target::Event(_))
            && [self.from, self.until]
                .into_iter()
                .flatten()
                .any(|position| position.log_index.is_some())
        {
            return Err("top-level call activation requires a transaction boundary");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub enum DeliveryRoute {
    Original,
    Shadow,
    Published(MonitorId),
}

impl DeliveryRoute {
    #[must_use]
    pub const fn subscription(self, physical: MonitorId) -> Option<MonitorId> {
        match self {
            Self::Original => Some(physical),
            Self::Shadow => None,
            Self::Published(id) => Some(id),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Monitor {
    pub activation: Activation,
    pub delivery: DeliveryRoute,
    pub decode_policy: crate::monitor::DecodePolicy,
    pub id: MonitorId,
    pub chain: Chain,
    pub target: Arc<Target>,
    pub start_block: BlockNumber,
    pub end_block: Option<BlockNumber>,
    pub generation: i64,
    pub cursor_hash: Option<crate::B256>,
    pub cursor: Cursor,
    pub completed: bool,
    pub enabled: bool,
    pub filter: Arc<Filter>,
}

#[derive(Clone)]
pub struct CompiledDescriptor {
    pub target: Arc<Target>,
    pub filter: Arc<Filter>,
}

type Revisions = HashMap<(i64, i64), CompiledDescriptor>;

#[derive(Clone, Default)]
pub struct DescriptorCache {
    chains: Arc<Mutex<HashMap<Chain, Arc<Mutex<Revisions>>>>>,
}

impl DescriptorCache {
    pub fn refresh<R>(
        &self,
        chain: Chain,
        rows: Vec<R>,
        key: impl Fn(&R) -> (i64, i64),
        load: impl Fn(&R, Option<CompiledDescriptor>) -> anyhow::Result<Monitor>,
    ) -> anyhow::Result<Vec<Monitor>> {
        let revisions = self.chains.lock().entry(chain).or_default().clone();
        let mut previous = revisions.lock();
        let mut active = HashMap::with_capacity(rows.len());
        let mut monitors = Vec::with_capacity(rows.len());
        for row in rows {
            let revision = key(&row);
            let monitor = load(&row, previous.get(&revision).cloned())?;
            active.insert(
                revision,
                CompiledDescriptor {
                    target: Arc::clone(&monitor.target),
                    filter: Arc::clone(&monitor.filter),
                },
            );
            monitors.push(monitor);
        }
        *previous = active;
        Ok(monitors)
    }

    pub fn remove(&self, chain: Chain) {
        self.chains.lock().remove(&chain);
    }
}

impl Monitor {
    #[must_use]
    pub fn covers(&self, block_number: BlockNumber) -> bool {
        self.enabled
            && !self.completed
            && block_number >= self.start_block
            && self.end_block.is_none_or(|end| block_number <= end)
    }

    #[must_use]
    pub fn next_block(&self) -> BlockNumber {
        self.cursor.next(self.start_block)
    }

    #[must_use]
    pub fn needs_block(&self, block_number: BlockNumber) -> bool {
        self.covers(block_number) && self.cursor.0.is_none_or(|cursor| cursor < block_number)
    }
}

#[cfg(test)]
mod tests {
    use alloy::dyn_abi::DynSolType;
    use alloy::primitives::Address;

    use super::*;
    use crate::abi::AbiParam;

    fn monitor() -> Monitor {
        Monitor {
            activation: crate::monitor::Activation::default(),
            delivery: crate::monitor::DeliveryRoute::Original,
            id: MonitorId::new(1).unwrap(),
            chain: Chain::new(1),
            target: Target::Call(crate::CallTarget {
                address: Address::ZERO,
                selector: [1, 2, 3, 4].into(),
                inputs: vec![AbiParam::new("value", DynSolType::Uint(256)).unwrap()],
            })
            .into(),
            start_block: 10,
            end_block: Some(12),
            decode_policy: crate::monitor::DecodePolicy::Strict,
            generation: 0,
            cursor_hash: None,
            cursor: Cursor(None),
            completed: false,
            enabled: true,
            filter: Filter::All.into(),
        }
    }

    #[test]
    fn caches_only_active_revisions_and_reloads_progress() {
        let cache = DescriptorCache::default();
        let chain = Chain::new(1);
        let load = |generation, cursor| {
            cache
                .refresh(
                    chain,
                    vec![(generation, cursor)],
                    |(generation, _)| (1, *generation),
                    |(generation, cursor), cached| {
                        let mut record = monitor();
                        if let Some(descriptor) = cached {
                            record.target = descriptor.target;
                            record.filter = descriptor.filter;
                        }
                        record.generation = *generation;
                        record.cursor = Cursor(*cursor);
                        Ok(record)
                    },
                )
                .unwrap()
                .remove(0)
        };
        let first = load(0, None);
        let next = load(0, Some(11));
        assert!(Arc::ptr_eq(&first.target, &next.target));
        assert!(Arc::ptr_eq(&first.filter, &next.filter));
        assert_eq!(next.cursor.0, Some(11));
        let changed = load(1, Some(11));
        assert!(!Arc::ptr_eq(&next.target, &changed.target));
        assert!(!Arc::ptr_eq(&next.target, &load(0, None).target));
        cache.remove(chain);
        assert!(cache.chains.lock().is_empty());
    }

    #[test]
    fn applies_range_and_state() {
        let mut monitor = monitor();
        assert!(!monitor.covers(9));
        assert!(monitor.covers(10));
        assert!(monitor.covers(12));
        assert!(!monitor.covers(13));
        monitor.enabled = false;
        assert!(!monitor.covers(10));
    }

    #[test]
    fn applies_cursor_progress() {
        let mut monitor = monitor();
        assert!(monitor.needs_block(10));
        monitor.cursor = Cursor(Some(10));
        assert!(!monitor.needs_block(10));
        assert!(monitor.needs_block(11));
    }
}

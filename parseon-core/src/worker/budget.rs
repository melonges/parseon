use std::mem::size_of;

use crate::{DecodedResult, DecodedValue, SourceLog};

#[derive(Debug, thiserror::Error)]
#[error("prepared data exceeds the configured byte budget")]
pub(crate) struct PreparedLimit;

pub(crate) struct Budget {
    pub(crate) remaining: usize,
}

impl Budget {
    pub(crate) fn new(remaining: usize) -> Self {
        Self { remaining }
    }

    pub(crate) fn take(&mut self, bytes: usize) -> anyhow::Result<()> {
        self.remaining = self.remaining.checked_sub(bytes).ok_or(PreparedLimit)?;
        Ok(())
    }
}

pub(crate) fn row_bytes(params: &[DecodedValue]) -> usize {
    fn value_bytes(value: &DecodedValue) -> usize {
        size_of::<DecodedValue>().saturating_add(match value {
            DecodedValue::Bytes(bytes) => bytes.len(),
            DecodedValue::String(value) => value.capacity(),
            DecodedValue::Sequence(values) => {
                values.iter().map(value_bytes).fold(0, usize::saturating_add)
            }
            _ => 0,
        })
    }
    params.iter().map(value_bytes).fold(size_of::<DecodedResult>(), usize::saturating_add)
}

pub(crate) fn log_bytes(log: &SourceLog) -> usize {
    size_of::<SourceLog>()
        .saturating_add(log.data.len())
        .saturating_add(log.topics.capacity().saturating_mul(32))
}

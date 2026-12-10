use alloy::dyn_abi::DynSolType;

use super::AbiError;

pub(super) const MAX_BYTES: usize = 1 << 20;
pub(super) const MAX_ITEMS: usize = 16_384;
const MAX_DEPTH: usize = 16;

fn invalid() -> AbiError {
    AbiError::Decode("malformed ABI payload or decoder resource limit exceeded".into())
}

pub(super) fn type_nodes(ty: &DynSolType, depth: usize) -> Result<usize, AbiError> {
    if depth > MAX_DEPTH {
        return Err(AbiError::Type("ABI nesting exceeds 16 levels".into()));
    }
    let count = match ty {
        DynSolType::Array(child) => type_nodes(child, depth + 1)?,
        DynSolType::FixedArray(child, len) => type_nodes(child, depth + 1)?.saturating_mul(*len),
        DynSolType::Tuple(fields) => fields.iter().try_fold(0usize, |total, field| {
            type_nodes(field, depth + 1).map(|child| total.saturating_add(child))
        })?,
        _ => 0,
    };
    if count >= MAX_ITEMS {
        return Err(AbiError::Type("ABI layout exceeds the item limit".into()));
    }
    Ok(1 + count)
}

pub(super) fn signature_size(signature: &str) -> Result<(), AbiError> {
    if signature.len() > 65_536 {
        return Err(AbiError::Parse("ABI fragment exceeds 65536 bytes".into()));
    }
    let (mut depth, mut dimensions) = (0usize, 0usize);
    for byte in signature.bytes() {
        match byte {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'[' => dimensions += 1,
            b']' | b'0'..=b'9' | b' ' => {}
            _ => dimensions = 0,
        }
        if depth > MAX_DEPTH + 1 || dimensions > MAX_DEPTH {
            return Err(AbiError::Type("ABI nesting exceeds 16 levels".into()));
        }
    }
    Ok(())
}

pub(super) fn validate(types: &[DynSolType], data: &[u8]) -> Result<(), AbiError> {
    if data.len() > MAX_BYTES || types.len() > MAX_ITEMS {
        return Err(invalid());
    }
    let mut budget = Budget { nodes: MAX_ITEMS, bytes: MAX_BYTES };
    budget.sequence(types.iter(), data)?;
    Ok(())
}

struct Budget {
    nodes: usize,
    bytes: usize,
}

impl Budget {
    fn sequence<'a>(
        &mut self,
        types: impl Iterator<Item = &'a DynSolType>,
        data: &[u8],
    ) -> Result<usize, AbiError> {
        let mut cursor = 0;
        for ty in types {
            self.nodes = self.nodes.checked_sub(1).ok_or_else(invalid)?;
            let slot = data.get(cursor..).ok_or_else(invalid)?;
            let width = if ty.is_dynamic() {
                let offset = word(slot)?;
                if offset % 32 != 0 {
                    return Err(invalid());
                }
                self.value(ty, data.get(offset..).ok_or_else(invalid)?)?;
                32
            } else {
                self.value(ty, slot)?
            };
            cursor = cursor.checked_add(width).ok_or_else(invalid)?;
        }
        if cursor > data.len() {
            return Err(invalid());
        }
        Ok(cursor)
    }

    fn value(&mut self, ty: &DynSolType, data: &[u8]) -> Result<usize, AbiError> {
        match ty {
            DynSolType::Array(element) => {
                let len = word(data)?;
                if len > self.nodes {
                    return Err(invalid());
                }
                self.sequence(std::iter::repeat_n(element.as_ref(), len), &data[32..])
            }
            DynSolType::FixedArray(element, len) => {
                if *len > self.nodes {
                    return Err(invalid());
                }
                self.sequence(std::iter::repeat_n(element.as_ref(), *len), data)
            }
            DynSolType::Tuple(fields) => self.sequence(fields.iter(), data),
            DynSolType::Bytes | DynSolType::String => {
                let len = word(data)?;
                self.bytes = self.bytes.checked_sub(len).ok_or_else(invalid)?;
                if len > data.len() - 32 {
                    return Err(invalid());
                }
                Ok(32 + len)
            }
            _ if data.len() >= 32 => Ok(32),
            _ => Err(invalid()),
        }
    }
}

fn word(data: &[u8]) -> Result<usize, AbiError> {
    let word = data.get(..32).ok_or_else(invalid)?;
    let (prefix, value) = word.split_at(32 - size_of::<usize>());
    if prefix.iter().any(|byte| *byte != 0) {
        return Err(invalid());
    }
    Ok(usize::from_be_bytes(value.try_into().map_err(|_| invalid())?))
}

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::commands::{
    PageLimit, ResultBounds, ResultFilter, ResultOperator, ResultPosition, ResultQuery,
};
use crate::ports::ResultRecord;
use crate::services::MonitorService;
use crate::{B256, MonitorId, Target};

#[derive(Debug, thiserror::Error)]
pub enum PageError {
    #[error("invalid result query: {0}")]
    Invalid(String),
    #[error("result cursor no longer matches the monitor generation or published watermark")]
    Stale,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Watermark {
    pub height: Option<u64>,
    pub hash: Option<B256>,
    pub generation: i64,
}

#[derive(Serialize, Deserialize)]
struct Token {
    version: u8,
    monitor: u64,
    physical: u64,
    logical_generation: Option<i64>,
    bounds: ResultBounds,
    watermark: Watermark,
    after: ResultPosition,
}

impl Token {
    fn encode(&self, key: &[u8]) -> anyhow::Result<String> {
        let mut bytes = serde_json::to_vec(self)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(key)?;
        mac.update(&bytes);
        bytes.extend_from_slice(&mac.finalize().into_bytes());
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }

    fn decode(text: &str, key: &[u8]) -> Result<Self, PageError> {
        let invalid = || PageError::Invalid("invalid result cursor".into());
        if text.len() > 8192 {
            return Err(invalid());
        }
        let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid())?;
        let (body, signature) = bytes
            .split_at_checked(bytes.len().checked_sub(32).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| invalid())?;
        mac.update(body);
        mac.verify_slice(signature).map_err(|_| invalid())?;
        serde_json::from_slice(body).map_err(|_| invalid())
    }
}

#[derive(Debug, Serialize)]
pub struct ResultPage {
    pub revision_id: u64,
    pub chain_id: u64,
    pub monitor_id: u64,
    pub watermark: Watermark,
    pub results: Vec<ResultRecord>,
    pub next_cursor: Option<String>,
}

fn result_filter(
    bounds: &ResultBounds,
    target: &Target,
) -> Result<Option<ResultFilter>, PageError> {
    match (&bounds.field, &bounds.value, bounds.op) {
        (None, None, None) => Ok(None),
        (Some(field), Some(value), op) if field.len().saturating_add(value.len()) <= 2048 => {
            let schema = match target {
                Target::AddressActivity(_) => {
                    return Err(PageError::Invalid(
                        "address activity has no ABI parameters".into(),
                    ));
                }
                Target::Call(c) => &c.inputs,
                Target::Event(e) => &e.params,
            };
            let (index, param) = schema
                .iter()
                .enumerate()
                .find(|(_, p)| &p.name == field)
                .ok_or_else(|| PageError::Invalid("unknown parameter field".into()))?;
            let op = op.unwrap_or_default();
            if op != ResultOperator::Eq
                && !matches!(
                    param.ty,
                    alloy::dyn_abi::DynSolType::Uint(_) | alloy::dyn_abi::DynSolType::Int(_)
                )
            {
                return Err(PageError::Invalid(
                    "ordered comparisons require an integer ABI parameter".into(),
                ));
            }
            let value =
                crate::filter::result_literal(param, matches!(target, Target::Event(_)), value)
                    .map_err(|e| PageError::Invalid(e.to_string()))?;
            Ok(Some(ResultFilter { index, op, value }))
        }
        _ => Err(PageError::Invalid("provide field and value together within 2048 bytes".into())),
    }
}

impl MonitorService {
    pub async fn results(
        &self,
        id: MonitorId,
        limit: PageLimit,
        bounds: ResultBounds,
        cursor: Option<&str>,
    ) -> anyhow::Result<ResultPage> {
        let revision = self.storage.published_revision(id).await?.unwrap_or(id);
        let logical_generation = if revision == id {
            None
        } else {
            Some(self.storage.get_monitor(id).await?.generation)
        };
        let page =
            self.read_revision(id, revision, limit, bounds, cursor, logical_generation).await?;
        if self.storage.published_revision(id).await?.unwrap_or(id) != revision
            || (logical_generation.is_some()
                && Some(self.storage.get_monitor(id).await?.generation) != logical_generation)
        {
            return Err(PageError::Stale.into());
        }
        Ok(page)
    }

    pub async fn revision_results(
        &self,
        id: MonitorId,
        revision: MonitorId,
        limit: PageLimit,
        bounds: ResultBounds,
        cursor: Option<&str>,
    ) -> anyhow::Result<ResultPage> {
        self.read_revision(id, revision, limit, bounds, cursor, None).await
    }

    async fn read_revision(
        &self,
        id: MonitorId,
        revision: MonitorId,
        limit: PageLimit,
        bounds: ResultBounds,
        cursor: Option<&str>,
        logical_generation: Option<i64>,
    ) -> anyhow::Result<ResultPage> {
        let monitor = self.storage.get_monitor(revision).await?;
        anyhow::ensure!(
            id == revision
                || monitor
                    .definition
                    .as_ref()
                    .and_then(|d| d.rebuild)
                    .is_some_and(|origin| origin.monitor_id == id.get()),
            crate::ports::storage::RegistryError::NotFound("revision")
        );

        let key = self.storage.result_token_key().await?;
        let mut watermark = Watermark {
            height: monitor.cursor,
            hash: monitor.cursor_hash,
            generation: monitor.generation,
        };
        let mut after = None;
        if let Some(cursor) = cursor {
            let token = Token::decode(cursor, &key)?;
            if token.version != 1 || token.monitor != id.get() || token.bounds != bounds {
                return Err(PageError::Invalid("cursor belongs to a different query".into()).into());
            }
            if token.logical_generation != logical_generation
                || token.physical != revision.get()
                || token.watermark.generation != watermark.generation
                || token.watermark.height > watermark.height
                || (token.watermark.height == watermark.height
                    && token.watermark.hash != watermark.hash)
            {
                return Err(PageError::Stale.into());
            }
            watermark = token.watermark;
            after = Some(token.after);
        }
        let from_block = bounds.from_block.unwrap_or(monitor.start_block);
        if bounds.to_block.is_some_and(|end| from_block > end) {
            return Err(PageError::Invalid("from_block exceeds to_block".into()).into());
        }
        let filter = result_filter(&bounds, &monitor.target)?;
        let mut page = ResultPage {
            revision_id: revision.get(),
            chain_id: monitor.chain.id,
            monitor_id: id.get(),
            watermark,
            results: Vec::new(),
            next_cursor: None,
        };
        if let Some(head) = watermark.height.filter(|height| *height >= from_block) {
            let query = ResultQuery {
                limit,
                from_block,
                to_block: head.min(bounds.to_block.unwrap_or(head)),
                after,
                filter,
            };
            page.results = self.storage.query_results(&monitor, query).await?;
            let current = self.storage.get_monitor(revision).await?;
            if current.generation != watermark.generation
                || current.cursor < watermark.height
                || (current.cursor == watermark.height && current.cursor_hash != watermark.hash)
            {
                return Err(PageError::Stale.into());
            }
            if page.results.len() > usize::from(limit.get()) {
                page.results.truncate(usize::from(limit.get()));
                if let Some(row) = page.results.last() {
                    page.next_cursor = Some(
                        Token {
                            version: 1,
                            monitor: id.get(),
                            physical: revision.get(),
                            logical_generation,
                            bounds,
                            watermark,
                            after: row.position()?,
                        }
                        .encode(&key)?,
                    );
                }
            }
        }
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cursor_mac_covers_query_watermark_and_position() {
        let token = Token {
            version: 1,
            monitor: 9,
            physical: 9,
            logical_generation: Some(4),
            bounds: ResultBounds {
                field: Some("amount".into()),
                op: Some(ResultOperator::Gte),
                value: Some("100".into()),
                ..Default::default()
            },
            watermark: Watermark {
                height: Some(18),
                hash: Some(B256::repeat_byte(7)),
                generation: 4,
            },
            after: ResultPosition { block_number: 12, index: 1, tx_hash: B256::repeat_byte(2) },
        };
        let text = token.encode(b"database-key").unwrap();
        let recovered = Token::decode(&text, b"database-key").unwrap();
        assert_eq!(recovered.after, token.after);
        assert_eq!(recovered.bounds, token.bounds);
        assert!(Token::decode(&text, b"another-database").is_err());
        let mut bytes = URL_SAFE_NO_PAD.decode(&text).unwrap();
        bytes[0] ^= 1;
        assert!(Token::decode(&URL_SAFE_NO_PAD.encode(bytes), b"database-key").is_err());
    }
}

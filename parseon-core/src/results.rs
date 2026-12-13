use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::commands::{
    PageLimit, ResultBounds, ResultFilter, ResultOperator, ResultPosition, ResultQuery,
};
use crate::filter::{Filter, FilterContext, FilterDefinition};
use crate::ports::{MonitorRecord, ResultRecord};
use crate::services::MonitorService;
use crate::{B256, MonitorId, Target};

#[derive(Debug, thiserror::Error)]
pub enum PageError {
    #[error("invalid result query: {0}")]
    Invalid(String),
    #[error("result cursor no longer matches the monitor generation or published watermark")]
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    #[serde(default)]
    publication: bool,
    bounds: ResultBounds,
    watermark: Watermark,
    after: ResultPosition,
}

#[derive(Clone, Copy)]
enum RevisionBound {
    Current(Option<i64>),
    Publication,
}

impl RevisionBound {
    fn token_generation(self) -> Option<i64> {
        match self {
            Self::Current(generation) => generation,
            Self::Publication => None,
        }
    }

    fn is_publication(self) -> bool {
        matches!(self, Self::Publication)
    }

    fn admits(self, snapshot: Watermark, current: Watermark) -> bool {
        if self.is_publication() {
            return snapshot == current;
        }
        snapshot.generation == current.generation
            && snapshot.height <= current.height
            && (snapshot.height != current.height || snapshot.hash == current.hash)
    }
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

fn compile_activity_filter(
    bounds: &ResultBounds,
    target: &Target,
) -> Result<Option<Filter>, PageError> {
    let Some(expression) = &bounds.activity_filter else { return Ok(None) };
    if !matches!(target, Target::AddressActivity(_)) {
        return Err(PageError::Invalid("activity_filter requires an address monitor".into()));
    }
    if serde_json::to_vec(expression).map_or(true, |json| json.len() > 2048) {
        return Err(PageError::Invalid("activity_filter exceeds 2048 bytes".into()));
    }
    FilterDefinition::prepare(expression.clone(), target)
        .map(|(_, filter)| Some(filter))
        .map_err(|error| PageError::Invalid(error.to_string()))
}

impl MonitorService {
    async fn filter_activity_results(
        &self,
        monitor: &MonitorRecord,
        mut query: ResultQuery,
        filter: &Filter,
    ) -> anyhow::Result<Vec<ResultRecord>> {
        let Target::AddressActivity(address) = monitor.target else {
            anyhow::bail!("activity filter requires an address monitor");
        };
        let wanted = usize::from(query.limit.get()) + 1;
        query.limit = PageLimit::new(200);
        let mut results = Vec::with_capacity(wanted);
        loop {
            let rows = self.storage.query_results(monitor, query.clone()).await?;
            let has_more = rows.len() > usize::from(query.limit.get());
            for row in rows {
                let ResultRecord::AddressActivity { tx_hash, block_number, activity, .. } = &row
                else {
                    anyhow::bail!("activity query returned a different result kind");
                };
                query.after = Some(row.position()?);
                if filter.evaluate(FilterContext::Activity {
                    address,
                    block_number: *block_number,
                    tx_hash: *tx_hash,
                    activity,
                })? {
                    results.push(row);
                    if results.len() == wanted {
                        return Ok(results);
                    }
                }
            }
            if !has_more {
                return Ok(results);
            }
        }
    }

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
        let bound = RevisionBound::Current(logical_generation);
        let page = self.read_revision(id, revision, limit, bounds, cursor, bound).await?;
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
        publication: bool,
    ) -> anyhow::Result<ResultPage> {
        let bound =
            if publication { RevisionBound::Publication } else { RevisionBound::Current(None) };
        self.read_revision(id, revision, limit, bounds, cursor, bound).await
    }

    async fn publication_watermark(&self, monitor: &MonitorRecord) -> anyhow::Result<Watermark> {
        let origin = monitor
            .definition
            .as_ref()
            .filter(|definition| definition.published)
            .and_then(|definition| definition.rebuild)
            .ok_or(crate::ports::storage::RegistryError::NotFound("published revision"))?;
        let coverage = self.storage.coverage(monitor.id, origin.through.checked_sub(1), 1).await?;
        let span = coverage
            .first()
            .filter(|span| span.through_block == origin.through)
            .ok_or(PageError::Stale)?;
        Ok(Watermark {
            height: Some(span.through_block),
            hash: Some(span.block_hash),
            generation: span.generation,
        })
    }

    async fn read_revision(
        &self,
        id: MonitorId,
        revision: MonitorId,
        limit: PageLimit,
        bounds: ResultBounds,
        cursor: Option<&str>,
        bound: RevisionBound,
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
        let publication = bound.is_publication();
        let logical_generation = bound.token_generation();
        let mut watermark = if publication {
            self.publication_watermark(&monitor).await?
        } else {
            Watermark {
                height: monitor.cursor,
                hash: monitor.cursor_hash,
                generation: monitor.generation,
            }
        };
        let mut after = None;
        if let Some(cursor) = cursor {
            let token = Token::decode(cursor, &key)?;
            if token.version != 1
                || token.monitor != id.get()
                || token.bounds != bounds
                || token.publication != publication
            {
                return Err(PageError::Invalid("cursor belongs to a different query".into()).into());
            }
            if token.logical_generation != logical_generation
                || token.physical != revision.get()
                || !bound.admits(token.watermark, watermark)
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
        let activity_filter = compile_activity_filter(&bounds, &monitor.target)?;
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
                tx_hash: bounds.tx_hash,
            };
            page.results = match activity_filter {
                Some(filter) => self.filter_activity_results(&monitor, query, &filter).await?,
                None => self.storage.query_results(&monitor, query).await?,
            };
            let current = self.storage.get_monitor(revision).await?;
            if (!publication && current.generation != watermark.generation)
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
                            publication,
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
            publication: false,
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

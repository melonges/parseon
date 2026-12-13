use std::collections::{BTreeMap, BTreeSet};

use alloy::transports::http::reqwest::Client;
use anyhow::Context;
use async_trait::async_trait;
use parseon_core::ports::source::{HistoricalLogPage, HistoricalLogSource};
use parseon_core::ports::{BlockRange, LogQuery, LogTarget};
use parseon_core::{Address, B256, BlockRef, Bytes, Chain, SourceLog};
use serde::Deserialize;

pub(crate) const LIVE_DEPTH: u64 = 128;

pub(crate) const fn dataset(chain: Chain) -> Option<&'static str> {
    match chain.id {
        1 => Some("ethereum-mainnet"),
        8453 => Some("base-mainnet"),
        _ => None,
    }
}

pub(crate) struct SqdArchive {
    client: Client,
}

impl SqdArchive {
    pub(crate) fn new() -> anyhow::Result<Self> {
        Ok(Self {
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .redirect(alloy::transports::http::reqwest::redirect::Policy::none())
                .build()?,
        })
    }
}

#[derive(Deserialize)]
struct Block {
    header: Header,
    #[serde(default)]
    logs: Vec<PortalLog>,
    #[serde(default)]
    transactions: Vec<PortalTransaction>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Header {
    number: u64,
    hash: B256,
    parent_hash: B256,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PortalLog {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
    transaction_index: u64,
    transaction_hash: B256,
    log_index: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PortalTransaction {
    transaction_index: u64,
    hash: B256,
}

#[async_trait]
impl HistoricalLogSource for SqdArchive {
    fn dataset(&self, chain: Chain) -> Option<&'static str> {
        dataset(chain)
    }

    async fn read_page(&self, chain: Chain, query: &LogQuery) -> anyhow::Result<HistoricalLogPage> {
        let dataset = self.dataset(chain).context("unsupported SQD chain")?;
        let filters: Vec<_> = query.targets().iter().map(|target| {
            let mut query = serde_json::json!({"address":[target.address()], "topic0":[target.topic0()], "transaction":true});
            for (i, topic) in target.indexed.0.iter().enumerate() {
                if let Some(value) = topic {
                    query[format!("topic{}",i+1)] = serde_json::json!([value]);
                }
            }
            query
        }).collect();
        let range = query.range();
        let end = range.end().min(range.start().saturating_add(1023));
        let body = serde_json::json!({
            "type":"evm", "fromBlock":range.start(), "toBlock":end, "includeAllBlocks":true,
            "fields":{"block":{"number":true,"hash":true,"parentHash":true},
                "transaction":{"transactionIndex":true,"hash":true},
                "log":{"address":true,"topics":true,"data":true,"transactionIndex":true,"transactionHash":true,"logIndex":true}},
            "logs": filters
        });
        let mut response = self
            .client
            .post(format!("https://portal.sqd.dev/datasets/{dataset}/finalized-stream"))
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            anyhow::ensure!(
                bytes.len().saturating_add(chunk.len()) <= 8 << 20,
                "SQD page exceeds 8 MiB"
            );
            bytes.extend_from_slice(&chunk);
        }
        let requested = BlockRange::new(range.start(), end).context("invalid SQD range")?;
        parse_page(dataset, chain, requested, query.targets(), &bytes)
    }
}

fn parse_page(
    source: &'static str,
    chain: Chain,
    requested: BlockRange,
    targets: &[LogTarget],
    bytes: &[u8],
) -> anyhow::Result<HistoricalLogPage> {
    let targets: BTreeMap<_, _> =
        targets.iter().map(|t| ((t.address(), t.topic0()), t.indexed)).collect();
    let mut logs = Vec::new();
    let mut first = None;
    let mut last: Option<BlockRef> = None;
    for line in
        bytes.split(|byte| *byte == b'\n').filter(|line| !line.iter().all(u8::is_ascii_whitespace))
    {
        let block: Block = serde_json::from_slice(line)?;
        let header = BlockRef {
            chain,
            number: block.header.number,
            hash: block.header.hash,
            parent_hash: block.header.parent_hash,
        };
        let expected = last.map_or(Some(requested.start()), |prev| prev.number.checked_add(1));
        anyhow::ensure!(
            Some(header.number) == expected && header.number <= requested.end(),
            "SQD returned a discontinuous interval"
        );
        anyhow::ensure!(
            last.is_none_or(|prev| prev.hash == header.parent_hash),
            "SQD parent hash mismatch"
        );
        first.get_or_insert(header);
        last = Some(header);
        let mut transactions = BTreeMap::new();
        for tx in block.transactions {
            anyhow::ensure!(
                transactions.insert(tx.transaction_index, tx.hash).is_none(),
                "duplicate SQD transaction position"
            );
        }
        let mut indices = BTreeSet::new();
        for log in block.logs {
            anyhow::ensure!(
                transactions.get(&log.transaction_index) == Some(&log.transaction_hash),
                "SQD log transaction mismatch"
            );
            let topic = log.topics.first().context("missing SQD event topic")?;
            anyhow::ensure!(
                targets
                    .get(&(log.address, *topic))
                    .is_some_and(|constraints| constraints.matches(&log.topics))
                    && indices.insert(log.log_index),
                "unexpected or duplicate SQD log"
            );
            logs.push(SourceLog {
                block_number: Some(header.number),
                block_hash: header.hash,
                transaction_index: log.transaction_index,
                transaction_hash: Some(log.transaction_hash),
                log_index: Some(log.log_index),
                address: log.address,
                topics: log.topics,
                data: log.data,
                removed: false,
            });
        }
    }
    logs.sort_unstable_by_key(|log| (log.block_number, log.log_index));
    Ok(HistoricalLogPage {
        source,
        first: first.context("SQD supplied no scan coverage")?,
        last: last.context("missing SQD boundary")?,
        logs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(number: u8, parent: u8) -> String {
        serde_json::json!({"header":{"number":number,"hash":B256::repeat_byte(number),"parentHash":B256::repeat_byte(parent)}}).to_string()
    }

    #[tokio::test]
    #[ignore = "queries public SQD Portal using pinned full-receipt comparison fixtures"]
    async fn archive_matches_two_pinned_receipt_digests() {
        use sha2::{Digest, Sha256};
        let archive = SqdArchive::new().unwrap();
        let topic = alloy::primitives::keccak256("Transfer(address,address,uint256)");
        for (id, first, contract, last_hash, digest) in [
            (
                1,
                26_595_759,
                "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
                "0xdd9629e2a1f7a0033f38a92848485f23a0c68b366be9c47dd74d89c35e8ab53e",
                "b175c5e380948a42274103ef9b4dc887878a4328c0597e6986857e4cce43a883",
            ),
            (
                8453,
                68_333_898,
                "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
                "0xd3daa5827db6b0f4068bad6b344d7a611aaf2d2d16b64e64a9e880a6fe35fa36",
                "3e9fc6757b3130a13185b7109d580c5fa3c746426921d7e5f564041a7c6cec3a",
            ),
        ] {
            let targets = vec![LogTarget::new(contract.parse().unwrap(), topic)];
            let mut rows = Vec::new();
            let mut next = first;
            while next <= first + 1 {
                let query =
                    LogQuery::new(BlockRange::new(next, first + 1).unwrap(), targets.clone());
                let page = archive.read_page(Chain::new(id), &query).await.unwrap();
                if page.last.number == first + 1 {
                    assert_eq!(page.last.hash, last_hash.parse::<B256>().unwrap());
                }
                next = page.last.number + 1;
                rows.extend(page.logs.into_iter().map(|log| {
                    serde_json::json!([
                        log.block_number,
                        log.transaction_index,
                        log.log_index,
                        log.transaction_hash,
                        log.address,
                        log.topics,
                        log.data
                    ])
                }));
            }
            assert_eq!(
                alloy::hex::encode(Sha256::digest(serde_json::to_vec(&rows).unwrap())),
                digest
            );
        }
    }

    #[test]
    fn validates_partial_empty_pages_and_rejects_missing_coverage() {
        let range = BlockRange::new(10, 15).unwrap();
        let parse = |rows: &str| parse_page("fixture", Chain::new(1), range, &[], rows.as_bytes());
        let page = parse(&format!("{}\n{}", header(10, 9), header(11, 10))).unwrap();
        assert_eq!((page.first.number, page.last.number), (10, 11));
        assert_eq!(page.logs, Vec::<SourceLog>::new());
        for rows in [
            String::new(),
            header(11, 10),
            format!("{}\n{}", header(10, 9), header(10, 9)),
            format!("{}\n{}", header(10, 9), header(11, 0)),
        ] {
            assert!(parse(&rows).is_err());
        }
    }
}

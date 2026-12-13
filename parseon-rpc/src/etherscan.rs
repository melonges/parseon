mod quota;
mod records;
#[cfg(test)]
mod tests;

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use alloy::transports::http::reqwest::{Client, redirect, retry};
use anyhow::{Context, bail, ensure};
use parseon_core::ports::{BlockRange, LogQuery, LogTarget};
use parseon_core::{Address, Chain, SourceLog, Url};
use serde_json::Value;
use tokio::sync::Mutex;

use quota::Quota;
pub(crate) use records::Candidate;
use records::quantity;

pub struct Etherscan {
    client: Client,
    url: Url,
    api_key: String,
    chains: Vec<u64>,
    page_size: usize,
    quota: Mutex<Quota>,
}

impl fmt::Debug for Etherscan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Etherscan").field("chains", &self.chains).finish_non_exhaustive()
    }
}

impl Etherscan {
    pub fn new(
        url: Url,
        api_key: String,
        chains: Vec<u64>,
        per_second: u32,
        per_day: u32,
        page_size: usize,
    ) -> anyhow::Result<Self> {
        let loopback = url.scheme() == "http"
            && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
            && url.path() == "/v2/api"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none();
        ensure!(
            url.as_str() == "https://api.etherscan.io/v2/api" || loopback,
            "invalid Etherscan endpoint"
        );
        ensure!(!api_key.trim().is_empty(), "missing Etherscan key");
        ensure!(!chains.is_empty() && !chains.contains(&0), "invalid Etherscan chains");
        ensure!(per_second > 0 && per_day > 0, "invalid Etherscan quota");
        ensure!((1..=1000).contains(&page_size), "Etherscan page size must be 1 to 1000");
        let client = Client::builder()
            .timeout(Duration::from_secs(15))
            .redirect(redirect::Policy::none())
            .retry(retry::never())
            .no_proxy()
            .build()?;
        Ok(Self {
            client,
            url,
            api_key,
            chains,
            page_size,
            quota: Mutex::new(Quota::new(per_second, per_day)),
        })
    }

    #[must_use]
    pub fn with_quota_file(mut self, path: PathBuf) -> Self {
        self.quota.get_mut().path = Some(path);
        self
    }

    pub(crate) fn supports(&self, chain: Chain) -> bool {
        self.chains.contains(&chain.id)
    }

    async fn request(
        &self,
        chain: Chain,
        mut url: Url,
        budget: &mut Budget,
    ) -> anyhow::Result<Value> {
        ensure!(self.supports(chain), "unsupported Etherscan chain");
        budget.requests = budget.requests.checked_sub(1).context("Etherscan request limit")?;
        url.query_pairs_mut()
            .append_pair("chainid", &chain.id.to_string())
            .append_pair("apikey", &self.api_key);
        self.quota.lock().await.reserve().await?;
        let mut response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Etherscan request failed"))?;
        let status = response.status();
        if matches!(status.as_u16(), 429 | 503) {
            let delay = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(crate::transport::retry_after)
                .unwrap_or(Duration::from_secs(5));
            self.quota.lock().await.pause(delay);
        }
        if status.as_u16() == 413 {
            return Err(RangeLimited.into());
        }
        ensure!(status.is_success(), "Etherscan HTTP failure {}", status.as_u16());
        let mut bytes = Vec::new();
        while let Some(chunk) =
            response.chunk().await.map_err(|_| anyhow::anyhow!("Etherscan read failed"))?
        {
            budget.bytes = budget
                .bytes
                .checked_sub(chunk.len())
                .context("Etherscan response budget exceeded")?;
            if bytes.len().saturating_add(chunk.len()) > 8 << 20 {
                return Err(RangeLimited.into());
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("invalid Etherscan JSON"))?;
        if value["status"] == "0" {
            let error = value["result"].as_str().unwrap_or_default().to_ascii_lowercase();
            if ["query timeout", "result window", "too many records", "smaller result dataset"]
                .iter()
                .any(|message| error.contains(message))
            {
                return Err(RangeLimited.into());
            }
            if error.contains("limit") || error.contains("invalid api key") {
                self.quota.lock().await.pause(Duration::from_secs(30));
            }
        }
        Ok(value)
    }

    pub(crate) async fn check_head(&self, chain: Chain, end: u64) -> anyhow::Result<()> {
        let mut url = self.url.clone();
        url.query_pairs_mut()
            .append_pair("module", "proxy")
            .append_pair("action", "eth_blockNumber");
        let value = self.request(chain, url, &mut Budget::default()).await?;
        ensure!(
            value["jsonrpc"] == "2.0"
                && value.get("error").is_none()
                && quantity(&value["result"])?.saturating_sub(end) >= 8,
            "Etherscan head unavailable or behind range"
        );
        Ok(())
    }

    async fn page(
        &self,
        chain: Chain,
        filter: Filter,
        range: BlockRange,
        page: usize,
        descending: bool,
        budget: &mut Budget,
    ) -> anyhow::Result<Vec<Value>> {
        let mut url = self.url.clone();
        let size = self.page_size;
        filter.set_query(&mut url, range, descending);
        url.query_pairs_mut()
            .append_pair("page", &page.to_string())
            .append_pair("offset", &size.to_string());
        let mut value = self.request(chain, url, budget).await?;
        let Some(Value::Array(rows)) = value.get_mut("result").map(Value::take) else {
            bail!("Etherscan returned no result array");
        };
        let valid = if rows.is_empty() {
            value["status"] == "0"
                && matches!(
                    value["message"].as_str(),
                    Some("No records found" | "No transactions found")
                )
        } else {
            value["status"] == "1" && value["message"] == "OK"
        };
        ensure!(valid && rows.len() <= size, "ambiguous Etherscan page");
        Ok(rows)
    }

    async fn pages<T>(
        &self,
        chain: Chain,
        filter: Filter,
        range: BlockRange,
        descending: bool,
        budget: &mut Budget,
        parse: &impl Fn(Value, u64) -> anyhow::Result<T>,
    ) -> anyhow::Result<Vec<T>> {
        let mut result = Vec::new();
        let mut last = if descending { range.end() } else { range.start() };
        for page in 1..=10_000 / self.page_size {
            let rows = self.page(chain, filter, range, page, descending, budget).await?;
            let count = rows.len();
            for row in rows {
                let number = quantity(&row["blockNumber"])?;
                let valid = if descending { range.start()..=last } else { last..=range.end() };
                ensure!(valid.contains(&number), "unexpected Etherscan height");
                if matches!(filter, Filter::Account(_, _))
                    && let Some(confirmations) = row.get("confirmations")
                {
                    ensure!(
                        quantity(confirmations)? > range.end() - number,
                        "Etherscan account index is behind the requested range"
                    );
                }
                result.push(parse(row, number)?);
                last = number;
            }
            if count < self.page_size {
                if matches!(filter, Filter::Logs(_)) && !result.is_empty() && last < range.end() {
                    let tail = BlockRange::new(last + 1, range.end()).expect("tail is ordered");
                    ensure!(
                        self.page(chain, filter, tail, 1, false, budget).await?.is_empty(),
                        "incomplete Etherscan log pages"
                    );
                }
                return Ok(result);
            }
        }
        Err(RangeLimited.into())
    }

    async fn scan<T: PartialEq>(
        &self,
        chain: Chain,
        filter: Filter,
        range: BlockRange,
        budget: &mut Budget,
        parse: impl Fn(Value, u64) -> anyhow::Result<T>,
    ) -> anyhow::Result<Vec<T>> {
        let mut pending = vec![range];
        let mut result = Vec::new();
        while let Some(span) = pending.pop() {
            let verified = async {
                let rows = self.pages(chain, filter, span, false, budget, &parse).await?;
                if matches!(filter, Filter::Logs(_)) {
                    ensure!(!rows.is_empty(), "no Etherscan logs to verify");
                }
                if matches!(filter, Filter::Account(_, "txlist")) {
                    ensure!(!rows.is_empty(), "no Etherscan transactions to verify");
                    let reverse = self.pages(chain, filter, span, true, budget, &parse).await?;
                    ensure!(
                        rows.iter().eq(reverse.iter().rev()),
                        "incomplete Etherscan transaction pages"
                    );
                }
                Ok(rows)
            }
            .await;
            match verified {
                Err(error) if error.is::<RangeLimited>() && span.start() < span.end() => {
                    let mid = span.start().midpoint(span.end());
                    pending
                        .push(BlockRange::new(mid + 1, span.end()).expect("right half is ordered"));
                    pending.push(BlockRange::new(span.start(), mid).expect("left half is ordered"));
                }
                other => result.extend(other?),
            }
        }
        Ok(result)
    }

    pub(crate) async fn logs(
        &self,
        chain: Chain,
        query: &LogQuery,
    ) -> anyhow::Result<Vec<SourceLog>> {
        let mut budget = Budget::default();
        let mut result = Vec::new();
        for &target in query.targets() {
            let logs = self
                .scan(chain, Filter::Logs(target), query.range(), &mut budget, |row, number| {
                    records::log(row, number, target)
                })
                .await?;
            let key = |log: &SourceLog| (log.block_number, log.log_index);
            ensure!(
                logs.windows(2).all(|pair| key(&pair[0]) < key(&pair[1])),
                "Etherscan logs repeated or unordered"
            );
            result.extend(logs);
        }
        result.sort_unstable_by_key(|log| (log.block_number, log.log_index));
        ensure!(
            result.windows(2).all(|p| p[0].block_number != p[1].block_number || p[0].log_index != p[1].log_index),
            "duplicate Etherscan log"
        );
        Ok(result)
    }

    pub(crate) async fn transactions(
        &self,
        chain: Chain,
        range: BlockRange,
        address: Address,
        transfers: bool,
    ) -> anyhow::Result<Vec<Candidate>> {
        let mut budget = Budget::default();
        let txlist = Filter::Account(address, "txlist");
        let mut result = self
            .scan(chain, txlist, range, &mut budget, |row, height| {
                records::candidate(row, height, address, false)
            })
            .await?;
        records::check_positions(&result, false)?;
        if transfers {
            for action in ["tokentx", "tokennfttx", "token1155tx"] {
                let rows = self
                    .scan(
                        chain,
                        Filter::Account(address, action),
                        range,
                        &mut budget,
                        |row, height| records::candidate(row, height, address, true),
                    )
                    .await?;
                records::check_positions(&rows, true)?;
                result.extend(rows);
            }
        }
        records::unique(result)
    }
}

#[derive(Clone, Copy)]
enum Filter {
    Logs(LogTarget),
    Account(Address, &'static str),
}

impl Filter {
    fn set_query(self, url: &mut Url, range: BlockRange, descending: bool) {
        let mut params = url.query_pairs_mut();
        let start = range.start().to_string();
        let end = range.end().to_string();
        match self {
            Self::Account(address, action) => {
                params
                    .append_pair("module", "account")
                    .append_pair("action", action)
                    .append_pair("startblock", &start)
                    .append_pair("endblock", &end)
                    .append_pair("address", &format!("{address:#x}"))
                    .append_pair("sort", if descending { "desc" } else { "asc" });
            }
            Self::Logs(target) => {
                params
                    .append_pair("module", "logs")
                    .append_pair("action", "getLogs")
                    .append_pair("fromBlock", &start)
                    .append_pair("toBlock", &end)
                    .append_pair("address", &format!("{:#x}", target.address()));
                let topics = [
                    Some(target.topic0()),
                    target.indexed.0[0],
                    target.indexed.0[1],
                    target.indexed.0[2],
                ];
                for (i, topic) in topics.iter().enumerate() {
                    if let Some(topic) = topic {
                        params.append_pair(&format!("topic{i}"), &format!("{topic:#x}"));
                        for (j, other) in topics.iter().take(i).enumerate() {
                            if other.is_some() {
                                params.append_pair(&format!("topic{j}_{i}_opr"), "and");
                            }
                        }
                    }
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Etherscan range limit exceeded")]
struct RangeLimited;

struct Budget {
    requests: usize,
    bytes: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self { requests: 64, bytes: 16 << 20 }
    }
}

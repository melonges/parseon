use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::thread::JoinHandle;

use parseon_core::B256;
use serde_json::json;

use super::*;

type Params = BTreeMap<String, String>;
const KEY: &str = "never-print-me";
const CHAIN: Chain = Chain::new(1);

fn fixture(pages: Vec<Value>) -> (Etherscan, JoinHandle<Vec<Params>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v2/api", listener.local_addr().unwrap());
    let client =
        Etherscan::new(endpoint.parse().unwrap(), KEY.into(), vec![1], 1000, 100, 2).unwrap();
    let server = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for value in pages {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&socket);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let url = Url::parse(&endpoint)
                .unwrap()
                .join(line.split_whitespace().nth(1).unwrap())
                .unwrap();
            let params: Params = url.query_pairs().into_owned().collect();
            assert_eq!(params["chainid"], "1");
            assert_eq!(params["apikey"], KEY);
            requests.push(params);
            while line != "\r\n" {
                line.clear();
                assert!(reader.read_line(&mut line).unwrap() > 0);
            }
            let body = value.to_string();
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
        requests
    });
    (client, server)
}

fn success(rows: Vec<Value>) -> Value {
    let mut response = json!({"status":"1","message":"OK"});
    response["result"] = Value::Array(rows);
    response
}

fn empty() -> Value {
    json!({"status":"0","message":"No records found","result":[]})
}

fn query() -> LogQuery {
    let mut target = LogTarget::new(Address::ZERO, B256::ZERO);
    target.indexed.0[1] = Some(B256::repeat_byte(2));
    LogQuery::new(BlockRange::new(1, 4).unwrap(), vec![target])
}

fn log(n: u8, index: u8) -> Value {
    json!({
        "blockNumber":format!("0x{n:x}"), "blockHash": B256::repeat_byte(n),
        "transactionHash":B256::repeat_byte(n+1), "transactionIndex":"0x",
        "logIndex":format!("0x{index:x}"), "address":Address::ZERO,
        "topics":[B256::ZERO,B256::repeat_byte(1),B256::repeat_byte(2)], "data":"0x"
    })
}

fn transaction(n: u8) -> Value {
    json!({"hash":B256::repeat_byte(n), "to": Address::ZERO, "blockNumber":n.to_string(), "transactionIndex":"0","blockHash":B256::repeat_byte(n+1)})
}

#[test]
fn endpoint_and_configuration_are_restricted() {
    let build = |url: &str, rate, size| {
        Etherscan::new(url.parse().unwrap(), KEY.into(), vec![1], rate, 100, size)
    };
    let official = "https://api.etherscan.io/v2/api";
    let client = build(official, 3, 1000).unwrap();
    assert!(client.supports(CHAIN));
    assert!(!client.supports(Chain::new(8453)));
    assert!(!format!("{client:?}").contains(KEY));
    assert!(build(official, 0, 10).is_err());
    assert!(build(official, 3, 1001).is_err());
    for url in [
        "http://api.etherscan.io/v2/api",
        "https://api.etherscan.io@other.invalid/v2/api",
        "http://127.0.0.1/v2/api?chainid=1",
        "https://other.invalid/v2/api",
    ] {
        assert!(build(url, 3, 1000).is_err());
    }
}

#[tokio::test]
async fn detects_lag_and_never_echoes_credentials() {
    let (client, server) = fixture(vec![
        json!({"jsonrpc":"2.0","id":1,"result":"0xc"}),
        json!({"jsonrpc":"2.0","id":1,"result":"0xb"}),
        json!({"status":"0","message":"NOTOK","result": KEY}),
    ]);
    client.check_head(CHAIN, 4).await.unwrap();
    assert!(client.check_head(CHAIN, 4).await.is_err());
    for _ in 0..2 {
        let error = client.check_head(CHAIN, 4).await.unwrap_err();
        assert!(!format!("{error:#?}").contains(KEY));
    }
    let requests = server.join().unwrap();
    assert_eq!(requests[0]["module"], "proxy");
    assert_eq!(requests[0]["action"], "eth_blockNumber");
}

#[tokio::test]
async fn retries_limited_ranges_from_the_start_then_checks_the_tail() {
    let (client, server) = fixture(vec![
        success(vec![log(1, 0), log(1, 1)]),
        json!({"status":"0","message":"NOTOK","result":"Query Timeout occured. Please select a smaller result dataset"}),
        success(vec![log(1, 0), log(1, 1)]),
        success(vec![log(2, 0)]),
        success(vec![log(3, 0)]),
        empty(),
    ]);
    let logs = client.logs(CHAIN, &query()).await.unwrap();
    assert_eq!(logs.len(), 4);
    assert_eq!(logs[0].transaction_index, 0);
    assert_eq!(logs[1].log_index, Some(1));
    let requests = server.join().unwrap();
    assert_eq!(requests[0]["module"], "logs");
    assert_eq!(requests[0]["action"], "getLogs");
    assert_eq!(requests[0]["topic0_2_opr"], "and");
    assert_eq!(requests[0]["topic2"], format!("{:#x}", B256::repeat_byte(2)));
    assert!(!requests[0].contains_key("topic1"));
    let ranges: Vec<_> = requests
        .iter()
        .map(|p| (p["fromBlock"].as_str(), p["toBlock"].as_str(), p["page"].as_str()))
        .collect();
    assert_eq!(
        ranges,
        [
            ("1", "4", "1"),
            ("1", "4", "2"),
            ("1", "2", "1"),
            ("1", "2", "2"),
            ("3", "4", "1"),
            ("4", "4", "1")
        ]
    );
}

#[tokio::test]
async fn rejects_ambiguous_empty_incomplete_and_duplicate_logs() {
    let mut mismatch = log(4, 0);
    mismatch["topics"][2] = json!(B256::ZERO);
    for pages in [
        vec![empty()],
        vec![json!({"status":"0","message":"NOTOK","result":"Query Timeout"}), empty()],
        vec![success(vec![])],
        vec![json!({"status":"0","message":"NOTOK","result":[]})],
        vec![success(vec![mismatch])],
        vec![success(vec![log(5, 0)])],
        vec![success(vec![log(3, 0), log(3, 1)]), success(vec![log(3, 1)]), empty()],
        vec![success(vec![log(3, 0), log(3, 1)]), success(vec![])],
        vec![success(vec![log(3, 0), log(3, 1)]), empty(), success(vec![log(4, 0)])],
    ] {
        let (client, server) = fixture(pages);
        assert!(client.logs(CHAIN, &query()).await.is_err());
        server.join().unwrap();
    }
}

#[tokio::test]
async fn mirrored_transaction_pages_and_repeated_transfer_candidates() {
    let (client, server) = fixture(vec![
        success(vec![transaction(1), transaction(2)]),
        empty(),
        success(vec![transaction(2), transaction(1)]),
        empty(),
        success(vec![transaction(3), transaction(3)]),
        success(vec![transaction(3)]),
        success(vec![transaction(3)]),
        empty(),
    ]);
    let rows = client.transactions(CHAIN, query().range(), Address::ZERO, true).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.number).collect::<Vec<_>>(), vec![1, 2, 3]);
    let requests = server.join().unwrap();
    let actions: Vec<_> = requests.iter().map(|p| p["action"].as_str()).collect();
    assert_eq!(
        actions,
        ["txlist", "txlist", "txlist", "txlist", "tokentx", "tokentx", "tokennfttx", "token1155tx"]
    );
    assert_eq!(requests[0]["sort"], "asc");
    assert_eq!(requests[0]["startblock"], "1");
    assert_eq!(requests[1]["page"], "2");
    assert_eq!(requests[2]["offset"], "2");
    assert_eq!(requests[2]["sort"], "desc");
}

#[tokio::test]
async fn rejects_missing_or_inconsistent_transactions() {
    let mut unrelated = transaction(1);
    unrelated["to"] = json!(Address::repeat_byte(1));
    let mut stale = transaction(1);
    stale["confirmations"] = json!("2");
    for pages in [
        vec![empty()],
        vec![success(vec![stale])],
        vec![success(vec![unrelated])],
        vec![json!({"status":"0","message":"NOTOK","result":"Query Timeout"}), empty()],
        vec![
            json!({"status":"0","message":"NOTOK","result":"Query Timeout"}),
            success(vec![transaction(1)]),
            success(vec![transaction(2)]),
        ],
        vec![
            success(vec![transaction(1), transaction(4)]),
            empty(),
            success(vec![transaction(4), transaction(2)]),
            success(vec![transaction(1)]),
        ],
        vec![success(vec![transaction(1)]), success(vec![transaction(2)])],
        vec![
            success(vec![transaction(1), transaction(2)]),
            success(vec![transaction(2)]),
            success(vec![transaction(2)]),
        ],
    ] {
        let (client, server) = fixture(pages);
        assert!(client.transactions(CHAIN, query().range(), Address::ZERO, false).await.is_err());
        server.join().unwrap();
    }
}

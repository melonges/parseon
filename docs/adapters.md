# Adapters

Parseon selects exactly one storage adapter at compile time. PostgreSQL is the default; the memory block cache is not feature-gated and can be disabled by setting `BLOCK_CACHE_SIZE=0`.

## Feature builds

```bash
# PostgreSQL
cargo build --release
cargo build --release --features webhook-sink

# MongoDB
cargo build --release --no-default-features --features mongodb-storage
cargo build --release --no-default-features --features mongodb-storage,webhook-sink
```

Enabling both `postgres-storage` and `mongodb-storage`, or enabling neither, is a compile error. All builds use `STORAGE_URL` and `STORAGE_WRITE_CONCURRENCY`. MongoDB builds also accept `STORAGE_DATABASE`, which defaults to `parseon`. Both drivers use their own connection-pool defaults.

The Dockerfile accepts the same comma-separated feature list through `PARSEON_FEATURES`:

```bash
docker build --build-arg PARSEON_FEATURES=mongodb-storage,webhook-sink -t parseon .
```

## MongoDB storage

MongoDB storage uses `chains`, `monitors`, `results`, and `counters` collections. Results share one document collection. Addresses and hashes are strings, byte values are BSON binary, 256-bit integers are decimal strings, and API reads retain Parseon's canonical JSON encoding.

Transactions require a replica set or sharded deployment. Parseon checks the deployment topology at startup and rejects standalone MongoDB before serving traffic. Monitor creation, atomic result/cursor commits, and chain/monitor cascade deletion use retryable transactions. Required unique identity and query-order indexes are created idempotently; there is no schema version or migration system. See the [MongoDB Rust transaction documentation](https://www.mongodb.com/docs/drivers/rust/current/crud/transactions/).

Start the persistent single-node development replica set and run the ignored integration test with:

```bash
docker compose --profile mongodb up -d
cargo test -p parseon-mongodb compose_crud -- --ignored --nocapture
```

Use `STORAGE_URL=mongodb://localhost:27017/?replicaSet=rs0`. There is intentionally no PostgreSQL importer, dual-write mode, or cross-storage migration path.

## Finalized spans and decode exceptions

The worker reads enabled, incomplete monitors from storage and schedules contiguous intervals with the same monitor membership. Disjoint intervals nearest the finalized head run first. A successful event scan publishes its results and covered range together, including spans with zero matches. Calls still commit in height order. A historical gap holds the affected cursors. Productive catch-up continues immediately while backlog remains. The worker refreshes the finalized head at the configured poll interval and on endpoint rotation.

With `BLOCK_CONCURRENCY` of two or more, one slot follows monitors within eight heights of finality while the remaining slots run historical fetches. Both use the same writer lease. At concurrency one, the worker plans live intervals first on each poll. `DEFAULT_BATCH_SIZE` bounds per-monitor work to 1,024 heights by default. `PREPARED_BYTES` defaults to 64 MiB per chain and bounds estimated queued log and decoded payloads. HTTP response buffers, loaded monitor definitions and database driver allocations also contribute to process RSS. Oversized log ranges split down to individual blocks. A single block exceeding its allocation leaves its cursor in place and reports an error. Transport buffers, ABI decoder scratch space, storage driver buffers and the separately bounded block cache use additional memory.

Both storage adapters grant one writer lease per enabled chain. A new owner or an expired lease increments the writer epoch. Each commit verifies that epoch, monitor generation, enabled state and expected prior cursor before publishing. Pausing and resuming a monitor changes its generation. A missing commit acknowledgement can be reconciled using the deterministic commit ID stored with each updated cursor. MongoDB bounds transaction retries by elapsed time. Monitor responses include the generation and hash of the last published boundary. A legacy cursor retains a null hash until its next verified publication. Filtered RPC range coverage relies on the registered source returning complete logs for the full requested interval.

Call and event monitor creation accepts `decode_policy`. The default `strict` policy leaves the cursor before a matching call or event whose ABI values cannot be decoded. Other eligible monitors can publish the same block. With `"decode_policy": "quarantine"`, Parseon stores the original transaction input or event topics and data, transaction and block identity, decoder version, generation and failure reason in the cursor transaction. Each successfully decoded candidate rejected by the filter leaves a compact position, block hash and transaction hash in the same transaction. Read them in chain order with `GET /monitors/{id}/rejections?limit=50`. Pass `next` as `after` to continue within the same revision. A null log index identifies a call. Published coverage marks the ranges that tracked these dispositions. Rebuilds compare rejection counts and identity digests over the tracked suffix. Candidates outside an explicit indexed topic scope are excluded before decoding.

`GET /monitors/{id}/exceptions?limit=50` returns the unresolved count and an ordered page of raw candidates. Pass the returned `next` position as `after` for the following page. Add `replay=true` to run the current decoder and filter on each candidate. The replay response reports the resulting values, filter decision or decoding error. Replay is a read operation. Historical result replacement requires a separately rebuilt monitor.

## ABI input and decoded values

The monitor and filter preview `signature` field accepts a human-readable function or event, a canonical function signature such as `claim()`, or the JSON text of one function or event fragment from a Solidity ABI. Anonymous events require additional matching semantics and are unsupported. For an overloaded name, select the fragment with the desired input types.

Tuple components retain their positional order. Both tuples and arrays use JSON arrays, including nested values. Integers remain exact decimal strings. PostgreSQL stores composite values as JSONB. MongoDB stores their canonical arrays and documents. An indexed tuple or array carries only its topic hash and is represented as `{"topic_hash":"0x…"}`. Filter these indexed values with a 32-byte hexadecimal literal. Composite fields accept equality and inequality against a typed positional array.

The decoder accepts ABI fragments up to 64 KiB, at most 16 nesting levels, at most 16,384 value nodes and up to 1 MiB of encoded data or expanded variable-length bytes per candidate. Array lengths and nested offsets are checked before allocating decoded values.

## JSON-RPC block source

Registration pins the endpoint's genesis hash and the height and hash returned by its finalized tag. The chain API returns this anchor. Starting a worker and replacing an RPC URL require the endpoint to serve the same genesis and checkpoint and to have reached the checkpoint. A registration created before this migration has a null anchor. Verify the history on a trusted endpoint, then send its URL with `PATCH /chains/{chain_id}` to establish the checkpoint. Keep prior exports for history indexed before anchors were recorded. A detected finalized conflict disables the registration and saves the height, expected hash and observed hash in `last_conflict`. After restoring a matching source, send `PATCH /chains/{chain_id}` with `enabled: true` to revalidate and resume.

A worker pins its RPC endpoint through publication. In-place rotation waits for that work to finish. Block-cache entries include chain, height, hash and parent hash. Each worker limits the cache to both `BLOCK_CACHE_SIZE` entries and `BLOCK_CACHE_BYTES` estimated bytes (64 MiB by default). Receipt validation checks the expected block number and hash on all three receipt paths. For log-bearing heights, the adapter checks each log's claimed block hash and transaction position against the block returned for that height. Call transaction positions come from the original full block, including positions occupied by contract creations.

A successful filtered range response from the trusted endpoint attests scan coverage, including empty heights. A block hash identifies a branch. It cannot prove a filtered endpoint returned every matching log. For a completeness audit, independently obtain the full transaction list and receipts for a sample of pinned blocks and compare their logs with the indexed results.

The Alloy adapter requests full transaction objects and rejects a block response when its number differs from the request or the endpoint returns hashes instead of full transactions. Call monitors request receipts only for transactions that match an indexed address and selector. Receipt outcomes must remain in the requested hash order; Parseon validates that invariant before decoding.

A single call candidate uses a targeted receipt request. For multiple candidates the adapter estimates the cost of targeted requests and whole-block receipts from the candidate count, the full onchain transaction count (including creations), batch capacity and recent successful request times on that endpoint. On a cold endpoint it weights each physical round trip like one additional batch of receipts. It keeps an exponentially weighted elapsed cost per work unit for each strategy and occasionally samples the alternative on similarly sized workloads. Unsupported whole-block or batch methods fall back to targeted batches or bounded singles. Authentication, transport and throttling errors stop the poll. RPC rotation resets learned costs and capabilities.

Event monitors use inclusive `eth_getLogs` ranges across each contiguous worker window. Address and topic pairs remain exact: Parseon groups compatible pairs into independent filters and executes those groups within `RPC_REQUEST_CONCURRENCY`. When a provider reports a range or result-size limit, the adapter bisects the range and retries each half. The adapter learns a width per endpoint and filter bucket from splits, duration and response size. Eight full-width responses of at most 64 KiB taking at most one second each permit a 25% increase, rounded up, to a ceiling of 65,536 heights. On a single height it partitions grouped targets, then falls back to validated block receipts when supported. It checks every transaction and log position before accepting fallback coverage. Successful results are sorted by block and log index before core decoding.

`RPC_REQUEST_CONCURRENCY` applies to every physical request, including split log queries and receipt fallbacks. After chain identification, the metrics record HTTP requests, JSON-RPC batch elements, uncompressed JSON payload bytes in each direction and time spent waiting for permits or throttling. HTTP 429 responses and recognized RPC throttles delay subsequent requests with exponential backoff and jitter. An HTTP Retry-After header establishes a minimum delay. Set `RPC_CREDIT_COUNT_HEADER` to the HTTP response header your provider documents as whole credits consumed by that physical request. Omit it for endpoints without this contract. The name applies to registered RPC endpoints in this deployment. `parseon_rpc_provider_credits_total` sums valid charges, including charges on error responses, and `parseon_rpc_credit_reports_total` counts those reports. Missing, repeated or malformed reports contribute no sample. Both metrics are labeled by chain. Use a billing rate from your own provider contract to convert observed credits into currency. Remaining quota, cumulative account usage, retry delay and prices are different quantities. RPC transport details are omitted from runtime status and logs so registered write-only endpoint URLs and credentials are not exposed.

Single-height worker scans pin `eth_getLogs` to the verified block hash. If the endpoint rejects this filter, Parseon reconciles the complete block receipt set against the same hash and transaction list. An identity change during that scan holds the cursor.

Manifest plans include a `history_probe` for the first pending finalized height. Its eight-second sampling budget covers chain identity and anchor checks plus the target read. Event samples use hash-pinned RPC logs and compare the selected SQD dataset when applicable. Call samples verify the full block and one available transaction receipt. Blocks without call transactions yield `partial`. A timeout, unavailable history or explicit pruning reports no successful sample. Plans with no pending finalized height report `nothing_pending`. The sample supplies evidence for one height. Full coverage comes from committed ranges.

## Proxy ABI activation

A monitor definition can include an immutable `activation` window. Its `from` position is inclusive and its `until` position is exclusive. Each position has a `block_number`, the onchain `transaction_index`, and an optional block-global `log_index`. Omitting `log_index` selects the start of the transaction. Call monitors accept transaction boundaries. Event monitors also accept log boundaries within one transaction.

For example, an upgrade in block 100, transaction 3, can change the indexed fields of an event beginning at log 12. Apply separate named manifests for the two ABI fragments using the matching boundaries below. Both monitors cover block 100. Their activation windows select the appropriate decoder before it processes each occurrence. A supplied activation height fills its corresponding omitted block bound. Explicit block bounds must match the activation heights.

```json
{"until": {"block_number": 100, "transaction_index": 3, "log_index": 12}}
```

```json
{"from": {"block_number": 100, "transaction_index": 3, "log_index": 12}}
```

## Address activity

Create a monitor or named manifest with `kind: "address_activity"`, `chain_id`, `address`, and optional inclusive `start_block` and `end_block`. The worker shares a full finalized block and its receipts across the address monitors covering that height. The RPC adapter tries whole-block receipts first, then requests transaction receipts in bounded batches if the whole set is unavailable. It uses individual requests for a single transaction or when the endpoint rejects batching. Empty blocks need no receipt requests. The worker checks each receipt against the transaction hash and index, the block identity and the positions of its logs before publishing coverage. A successful deployment has `to: null`. Pre-EIP-658 receipts with only a state root cannot establish execution status.

Each matching transaction has one result containing `from`, nullable `to`, decimal `value_wei`, `succeeded`, `roles` and `logs`. For a reverted transaction, the value is the amount attempted. Top-level roles are `sender`, `recipient`, and `created_contract`. Each matching log records its emitter, topics, raw data, index, and roles. Anonymous or malformed logs emitted by the monitored address retain their raw data and have `token: null`.

Recognized token layouts supply participant roles, decimal quantities or token IDs, and approval flags. `ApprovalForAll` uses the same event layout in ERC-721 and ERC-1155, so its standard is recorded as `erc721_or_erc1155`. [ERC-20](https://eips.ethereum.org/EIPS/eip-20), [ERC-721](https://eips.ethereum.org/EIPS/eip-721), [ERC-1155](https://eips.ethereum.org/EIPS/eip-1155).

Set `filter` at monitor or manifest creation. This example keeps transactions in which the monitored wallet received a token from the given contract.

```json
{
  "activity": {
    "succeeded": true,
    "token_log": {
      "contract": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
      "event": "Transfer",
      "role": "token_to"
    }
  }
}
```

All supplied activity conditions must match. Use `role` for a role anywhere in the transaction, or `token_log` to require a recognized event and participant role within one log from the specified contract. A matched result retains its full ordered set of wallet-matching logs, even if only one qualified for the filter. Compose conditions with `and`, `or` and `not`. Optional `min_value_wei` and `max_value_wei` are inclusive decimal bounds on the attempted top-level native value. Include `succeeded: true` to require that the transaction executed successfully. New address activity results and their delivery records include `block_timestamp` in Unix seconds. Rebuild historical revisions to recover timestamps from their source.

Preview the expression at `POST /filters/preview` using a sample with `kind: "address_activity"`, the monitored `address`, `block_number`, `tx_hash` and an `activity` object containing `from`, `to`, `succeeded`, `value_wei`, `roles` and `logs`. The sample can come from an existing result or be supplied by the caller.

## Etherscan V2 historical backfills

The default deployment uses JSON-RPC. To try Etherscan for sparse history, set `ETHERSCAN_API_KEY` in the server's environment and configure the following settings. Keep the key out of manifests and registered RPC URLs. The service sends chain IDs, target addresses, historical ranges and any selected event topics to Etherscan. Only enable this for data you are willing to share.

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `ETHERSCAN_CHAINS` | `1` | Comma-separated chain IDs covered by your [plan](https://docs.etherscan.io/supported-chains). Other chains stay on their configured sources. |
| `ETHERSCAN_TARGETS` | `call,address` | Eligible monitor types. Include `event` to try historical log discovery. |
| `ETHERSCAN_REQUESTS_PER_SECOND` | `3` | Request starts paced across all chains in this process. Divide the allowance across processes sharing a key. |
| `ETHERSCAN_REQUESTS_PER_DAY` | `100000` | Daily request allowance. Set both limits to fit the [API quota](https://docs.etherscan.io/rate-limits) left after other uses of the same key. |
| `ETHERSCAN_QUOTA_FILE` | unset | Optional dedicated, persistent JSON file for the daily UTC counter. Give the service a writable parent directory and use a separate path per key. Replicas sharing a file need working file locks. Without a file, usage is counted in memory until restart. |
| `ETHERSCAN_PAGE_SIZE` | `1000` | Rows requested per page, from 1 through 1,000. |
| `ETHERSCAN_URL` | `https://api.etherscan.io/v2/api` | The replay also accepts HTTP at `/v2/api` on IPv4 or IPv6 loopback. Use a dummy key there. Redirects are disabled. |

Register a chain and its monitors as usual. RPC determines the finalized head. A complete backfill range must end at least 128 heights behind that head and Etherscan's reported head must be at least eight heights beyond the requested end. The most recent heights use RPC. Manifest `source` describes the planned strategy. The one-height `history_probe` still checks the registered RPC endpoint.

**Calls and address activity.** For spans of at least 16 heights, all transaction targets sharing a span must be eligible. Parseon checks the [normal transaction list](https://docs.etherscan.io/api-reference/endpoint/txlist) in both directions for each address. Activity discovery also uses [ERC-20](https://docs.etherscan.io/api-reference/endpoint/tokentx), [ERC-721](https://docs.etherscan.io/api-reference/endpoint/tokennfttx) and [ERC-1155](https://docs.etherscan.io/api-reference/endpoint/token1155tx) feeds. RPC log filters independently cover arbitrary emissions, approvals and recognized token participant positions, including operators. Parseon verifies candidate transaction hashes and positions against RPC blocks. If at least one third of the heights have candidates, it uses the regular full scan.

For sparse ranges the worker reads full RPC blocks at candidate heights, event hits and the range end. Call matches use canonical execution outcomes. Activity matches use complete validated receipts at those heights. Repeated transfers remain separate logs in one transaction result. The worker commits intervening empty spans with RPC boundary hashes and restarts at each monitor's first uncommitted height.

**Events.** When selected, Etherscan takes precedence over SQD on allowlisted chains. Parseon pages [filtered logs](https://docs.etherscan.io/api-reference/endpoint/getlogs-address-topics) by address, signature, indexed topics and inclusive range. It checks for a missing suffix after the final hit and compares all matching logs at each hit height and the range end with RPC, including block hash, transaction position, log index and contents. Single-height pinned queries use RPC. The [local comparison](../benchmarks/replay/README.md#compare-etherscan-v2-with-rpc) shows the extra cost of verification on endpoints that already serve efficient ranged logs.

**Coverage and limits.** The adapter bisects ranges on result limits and discards partial pages from a failed attempt. Each log query or account scan has a 64-request and 16 MiB response budget, with at most 8 MiB per response. A discovery attempt has a 30-second deadline. Quota exhaustion, unavailable quota files, lag, empty normal transaction or event scans, ambiguous pages, inconsistent identities and failed checks select a fresh RPC scan. RPC failures hold the affected cursor and finalized checkpoint conflicts suspend the chain.

Opting in means trusting the explorer's index for completeness between verified hits. Consistent omissions from both transaction orderings or an entire interior log height can escape these checks. Leave the key unset for RPC-only indexing, or compare a pinned sample with an independent full scan before relying on an explorer for a workload.

Each historical source selection logs the chain, range, target and source. Inspect `parseon_backfill_ranges_total` in `/metrics` with `target` set to `transactions` or `event` and `source` set to `etherscan-v2+rpc`, `json-rpc-fallback`, `json-rpc` or `sqd-finalized-events+rpc`. Retries count as further reads. Use the monitor coverage endpoint for committed progress.

## SQD historical event source

Set `SQD_ARCHIVE=true` to opt into SQD's Ethereum mainnet (1) and Base mainnet (8453) finalized event archives. This sends monitored addresses, event signatures, selected indexed topics and block ranges to the public SQD Portal. All other chains, calls, receipts and the most recent 128 finalized heights use registered RPC endpoints. The deployment's default is RPC-only.

The adapter requests every header, including heights without matching logs. It checks height continuity, parent links, log positions and transaction identities. Each page ends at its last supplied header, allowing short pages to resume from the following height. The RPC endpoint must agree on each page's last header and on normalized logs across its trailing `SQD_OVERLAP_BLOCKS` heights (default 4). Unavailable, discontinuous, oversized or disagreeing responses cause a fresh RPC scan of the requested span before any publication. Each SQD page is capped at 1,024 heights and 8 MiB. The operator trusts SQD for completeness of accepted page interiors. [SQD Portal stream contract](https://docs.sqd.dev/en/portal/evm/api)

## eRPC gateway

eRPC is an external JSON-RPC gateway, not a Rust `BlockSource` adapter. Start the included development gateway with:

```bash
docker compose --profile erpc up -d
```

The development config pins the eRPC image to the `0.1.1` release, sets a 3 GiB container memory limit with `GOMEMLIMIT=2700MiB`, and registers the top 5 mainnet EVM chains by TVL from [chainlist.org](https://chainlist.org/rpcs.json) as explicit `networks`/`upstreams`, with an in-memory cache for finalized responses. The generator probes each candidate URL with `eth_getBlockByNumber(["latest", false])` and ranks endpoints by chainlist.org's algorithm — higher block height first, ties broken by lower latency — so dead, stale, and slow endpoints sink to the bottom and failures are dropped. Regenerate with `python3 scripts/gen_erpc.py --top 5` (pass `--filter-stale` to also drop endpoints >3 blocks behind or >5s slower than the chain leader, or `--top 0` to include every mainnet EVM chain). Register each complete [eRPC route](https://docs.erpc.cloud/operation/url), unchanged, through Parseon's chain API:

```bash
curl -X POST http://localhost:8080/chains \
  -H 'content-type: application/json' \
  -d '{"rpc_url":"http://localhost:4000/main/evm/8453","enabled":true}'
```

The bundled chainlist upstreams are public, rate-limited, and best-effort; the generator's probe filter weeds out dead, unauthorized, and chain ID-mismatched endpoints at config time, but transient 429s still appear in the bootstrap logs. eRPC retries in the background and routes around failed upstreams. Production deployments should replace them with multiple private providers/upstreams, credentials, limits, and failure policies in eRPC instead of relying on the [free public discovery catalog](https://docs.erpc.cloud/free).

Smoke-check chain ID, finalized head, block fetching, and JSON-RPC batching before registration:

```bash
curl http://localhost:4000/main/evm/8453 -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}'
curl http://localhost:4000/main/evm/8453 -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["finalized",false]}'
curl http://localhost:4000/main/evm/8453 -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x1",true]}'
curl http://localhost:4000/main/evm/8453 -H 'content-type: application/json' \
  -d '[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_getBlockByNumber","params":["finalized",false]}]'
```

Metrics are exposed by eRPC on port `4001`. Its cache shape follows the [official cache configuration model](https://docs.erpc.cloud/config/example).

## Reading finalized results

`GET /monitors/{id}/results?limit=200` returns the chain and monitor IDs, the published watermark (height, hash, generation), results, and a nullable `next_cursor`. Pass the cursor with the same query parameters to continue. Pages sort by descending block and occurrence position. New publications can arrive between pages. A monitor generation change invalidates its tokens. Storage holds the signing key so a token works across restarts and replicas. Keep this key in database backups.

Use `from_block` and `to_block` for inclusive height bounds. Use `field`, `value` and optional `op` to filter by a named scalar ABI parameter. Equality (`eq`) is the default. Integer parameters support `gt`, `gte`, `lt` and `lte`. For example, `?field=amount&op=gte&value=1000000000000000000` keeps the full 256-bit precision. MongoDB schema version 2 backfills fixed-width numeric sort keys for existing rows before serving queries. Integers use decimal strings and binary values use hexadecimal. New rows include the block hash, source transaction index, publication generation and call sender or event emitter. Pre-upgrade rows retain their results and show null for previously unrecorded identity fields. PostgreSQL uses ordinal columns (`p0`, `p1`, …) in ABI schema order. Parameter names remain available through the monitor API.

Use `tx_hash` to look up a transaction within either the current or a physical monitor revision. Use the URL-encoded `activity_filter` parameter to narrow an address activity export with the same expression accepted at monitor creation. Pass the same query parameters with every page cursor. The query evaluates the retained matches and leaves the monitor definition and delivery stream intact.

Read the committed spans at `GET /monitors/{id}/coverage?limit=200`. Each span records the inclusive start and end, generation, end hash, end parent hash and commit ID. Continue with `after_block` set to the last `through_block`. Empty scans appear alongside scans with matches. For a database upgraded from an earlier release, coverage starts with the first new commit. A shadow rebuild can recover earlier coverage when its source still serves the interval.

A filter on `topics.from` addresses the ABI-indexed parameter named `from`. A positive equality, alone or in a conjunction, restricts the candidate logs before ABI decoding. Use the same typed literal as for `params.from`. Logs outside this topic selection cannot create decoder exceptions for that monitor. An unscoped monitor sharing the same target still receives every candidate. Disjunctions, negations, non-indexed comparisons and the ordinary `params.*` filter use local evaluation. Parseon checks the full filter on every successfully decoded candidate.

## Webhook delivery

Build with `webhook-sink` and configure `WEBHOOK_URL` and `WEBHOOK_SECRET`. Both storage adapters write the payload in the same transaction as the corresponding results and cursor or revision switch. Deliveries are at least once and ordered within each destination, chain and logical monitor subscription. The version 2 envelope includes `operation`, `delivery_id`, subscription `sequence`, `chain_id`, `monitor_id`, `generation`, `block_number` and `block_hash`.

- An `apply` delivery has a `results` array. New jobs also include the physical `revision_id`. Each result includes its source transaction index and hash. An event also carries its emitter and log index. A call carries its sender and recipient. An address activity result carries the same transaction details, roles and ordered matching logs as the results API.
- A `revision_changed` delivery includes `previous_revision_id` and `revision_id` for the physical revisions. Its block identity marks the last height covered at publication, and its generation is that of the new revision at the switch. Previously queued jobs retain their earlier sequence numbers. If retention cannot accommodate the notification, publication returns HTTP 409 and the switch rolls back. Retry after deliveries drain or increase `WEBHOOK_RETENTION_BYTES` if the notification cannot fit.

Verify the lowercase hex HMAC-SHA256 in `X-Parseon-Signature` over the ASCII `X-Parseon-Timestamp`, a literal period and the exact HTTP body bytes. Check the timestamp against a short receiver-side clock window. Insert the delivery ID under a unique constraint and apply its effects in the same receiver transaction. Return a 2xx acknowledgement after that transaction commits. For example, with PostgreSQL:

```sql
INSERT INTO received_deliveries (delivery_id) VALUES ($1)
ON CONFLICT (delivery_id) DO NOTHING RETURNING delivery_id;
```

Apply effects only when this statement returns the ID. A lost acknowledgement causes another attempt with the same ID. Successful acknowledgement removes the payload and retains the subscription sequence.

`WEBHOOK_CONCURRENCY` defaults to 16. Each HTTP attempt times out after ten seconds. Workers lease the oldest unacknowledged job in each subscription for 45 seconds. Network failures, 408, 425, 429 and server errors retry with exponential delay up to 32 seconds. Redirects and permanent client rejections block the subscription at its dead letter. Read queue depth, retained payload bytes, blocked subscriptions and oldest enqueue time at `GET /deliveries`. Inspect up to 100 blocked heads with `GET /deliveries/dead` and continue with `?after=<last subscription>`. After correcting the receiver, use `POST /deliveries/{subscription}/{sequence}/redrive`.

`WEBHOOK_RETENTION_BYTES` defaults to 256 MiB of serialized payload per subscription. A full subscription makes the result transaction roll back and backfill resume once capacity returns. Total disk use depends on the number of subscriptions and database overhead. Delivery jobs survive monitor deletion. Changing the destination URL selects a separate queue. Reuse the original URL to drain its backlog.

Worker polls reload cursor, enablement and completion state from storage. Each storage adapter shares compiled ABI targets and filters across both lanes for the active monitor generations. A poll reuses the lane’s decoder index while its ordered monitor IDs and generations match. The Prometheus counter `parseon_monitor_index_total` counts polls by chain and `reused` or `rebuilt` result.

### Synchronizing a copy after a revision switch

A consumer using webhooks as notifications can record and acknowledge a revision switch with its normal delivery ID deduplication. A consumer maintaining a copy can fetch `GET /monitors/{id}/revisions/{revision_id}/results?publication=true&limit=200` and verify that the watermark matches the switch. Pass each `next_cursor` with the same query parameters. This endpoint keeps the result set and watermark fixed at publication while the revision advances, pauses or becomes inactive. The previous revision remains readable through its own physical results route.

Stage each page and its next cursor in one transaction. When the export is complete, replace the previous results through the switch, save the new revision and record the delivery ID and sequence atomically. Acknowledge the notification after committing the replacement. Parseon holds later deliveries in the same subscription until then.

The [SQLite reference receiver](../examples/webhook_receiver.py) starts at sequence one for a new subscription. Start it before indexing to collect all history. A subscription created after indexing has begun receives subsequent deliveries and can synchronize historical results at the next revision switch. Configure Parseon's `WEBHOOK_URL` as `http://127.0.0.1:8090/webhook` and set the same `WEBHOOK_SECRET` for both processes. Set the receiver's `PARSEON_API_TOKEN` to a reader credential if the results API requires authentication.

```sh
python3 examples/webhook_receiver.py --api http://127.0.0.1:8080 --db receiver.sqlite
```

For an interrupted export, restart the receiver with the same SQLite database. Parseon redelivers the switch and the receiver continues from the committed cursor. Incomplete exports return HTTP 503 to request a retry. Preserve the receiver database and Parseon's results signing key in backups. Keep the physical revision available until the consumer has acknowledged the switch. If an operator restores the data with a different results signing key, delete the pending export and its staged rows together in one receiver transaction. Parseon retries the notification and the receiver restarts that export from the first page.

### Backfill limits and retries

`MAX_COMMIT_ROWS` defaults to 1,000. A transaction covers at most this many monitors and contains at most this many decoded results, filter rejections and decode exceptions in total. The worker splits event windows between heights, including after 250 ms spent accumulating rows. It partitions large overlapping monitor groups before writing them. When a single monitor exceeds the limit within one indivisible block, its cursor stays before that block. Increase the limit to publish that monitor. Both storage adapters have a 30-second transaction deadline and reconcile unknown commit outcomes against durable coverage.

When `STORAGE_WRITE_CONCURRENCY` exceeds one, historical work can use at most one fewer permit than the process-wide limit. Live commits share the globally fair write queue. At capacity one, both use the same permit. A slow commit holds its permit through its database outcome and the per-chain preparation window applies backpressure to fetching. Same-chain transactions still serialize publication of the chain checkpoint.

An unavailable range retries with exponential delay from the poll interval, capped at 30 seconds. The retry key includes the monitor, generation and next uncommitted height. Healthy ranges can immediately consume another batch. If a multi-height write exceeds webhook retention, the worker replans and publishes the contiguous prefix before the first delivery that exceeded the cap. A subscription whose next block cannot fit backs off independently from overlapping monitors. A block larger than the cap requires a higher limit before that monitor can advance.

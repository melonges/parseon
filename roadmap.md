# Parseon roadmap

Parseon turns finalized EVM calls, events and address activity into queryable results. Operators run one service, own the data and can verify what each monitor has covered.

## Current baseline · v0.9.0

A monitor can follow a wallet, a contract call or an event across a bounded history or up to the latest finalized block. A single deployment can follow multiple chains. PostgreSQL and MongoDB persist results and cursor hashes together. Operators can review a rebuilt revision before publication, read results at a fixed watermark and retry signed webhook deliveries.

The [changelog](CHANGELOG.md) covers earlier releases. See the [adapter guide](docs/adapters.md) for source and delivery guarantees and the [operations guide](docs/operations.md) for deployment and recovery.

## Milestones

The sequence below describes priorities. Before 1.0, compatible changes can ship in patch releases. Reserve minor version bumps for breaking changes.

### v0.9.x · Keep independent monitors moving

Implemented. [Mixed replay and address benchmarks](benchmarks/replay/README.md)

A missing transaction receipt should hold the address monitor that needs it. An event monitor sharing the range should continue when its logs and block identity can be verified independently. A conflicting finalized hash must still suspend the chain.

- Add a mixed replay that withholds one receipt, restarts the worker and finally restores the receipt. Verify that only dependent cursors wait and all results match a clean replay.
- When whole-block receipts are unavailable, try bounded receipt batches on compatible endpoints before falling back to individual calls.
- Measure requests, response bytes, time to catch up and live publication lag on sparse and busy ranges with one and many addresses. Compare results with an independent full-receipt scan on both storage backends.

### v0.10 · Filter and query address activity

Implemented. [Address activity filters and result queries](docs/adapters.md#address-activity)

A user should be able to ask “When did this wallet receive this token?” and subscribe to the same rule.

- Support transaction success, address role and native value in activity filters, previews and result queries. Distinguish attempted value on a reverted transaction from a successful transfer.
- Match the token contract, event and participant role within one log. An approval for token A and a transfer of token B in one transaction must never count as receiving token A.
- Include block timestamps in results and deliveries. Allow transaction-hash lookup within a monitor.
- Preserve one result per matching transaction with its ordered logs. Apply monitor filters before storage and delivery. A query filter only narrows the stored results.

**Acceptance test.** Replay a self-transfer, a revert and a transaction with multiple token contracts. Verify the same matched transaction identities in preview, paginated results, rebuilt revisions and signed deliveries on both backends.

### v0.11 · Keep consumers in sync after a revision

Implemented. [Revision notifications and receiver recovery](docs/adapters.md#webhook-delivery)

Publishing a changed filter can remove historical results from the active revision. A consumer maintaining a copy needs to know when to refresh its data.

- Add an ordered revision-change notification with the old and new revision IDs and the block height and hash where publication switched. Commit the notification with the switch. Previously queued deliveries must precede it.
- Let a receiver resume a pinned export of the new revision through that height, replace the affected history and then apply later deliveries. Document retry and deduplication behavior separately for notification-only consumers and consumers maintaining a copy.
- Provide a small reference receiver and a recovery procedure for interrupted exports.

**Acceptance test.** Extend the [publication replay](benchmarks/replay/publication.py). After a filter excludes blocks 1–4, interrupt the export, redeliver the notification and restart the receiver. Its final copy must contain exactly the active results for blocks 5–14. The old revision must remain readable.

### v0.12 candidate · Discover contracts from factory events

Prioritize this milestone if operators repeatedly maintain growing lists of contracts. Otherwise proceed to the 1.0 readiness work.

Let one monitor discover pools from a factory's creation events and follow each pool's swaps. Persist the creation position and child membership so a restart or rebuild discovers exactly the same contracts. Define how to handle initialization logs earlier in the creation transaction.

**Acceptance test.** Compare a discovered set against an independently enumerated set. Include multiple creations in one block, activity in the creation transaction, a restart during discovery and a shadow rebuild. Check for missing and duplicate results.

## v1.0 · Dependable self-hosted indexing

Repository readiness work covers the [compatibility contract](docs/compatibility.md), [deployment and recovery](docs/operations.md), and automated upgrade, backup and standby drills. The independent operator trials and multi-day workload run remain release gates.

Keep finalized indexing as the default. A finalized checkpoint conflict must stop the affected chain, show the conflicting hashes and provide a tested recovery procedure.

- Publish compatibility rules for the HTTP API, manifests, pagination, webhook envelopes and supported SQL access. State which database objects operators can query directly and how migrations affect them.
- Verify upgrades from populated v0.9 databases on both backends. Restore backups with active revisions, pending deliveries and receiver deduplication records. Compare result digests, cursor hashes and delivery sequences after recovery.
- Provide versioned container images, a tested production Compose deployment and alerts for stalled cursors, finalized conflicts and aging webhook queues. Measure recovery time in a standby failover drill.
- Complete [three independent operator trials](benchmarks/replay/OPERATOR_TRIAL.md) and a multi-day run on the chosen workload. Publish the ranges, source costs, publication lag, recovery times and any discrepancies. Require no unexplained gaps or duplicate effects after receiver deduplication. Use the [replay report](benchmarks/replay/README.md) to distinguish local measurements from operator experience.

## Etherscan V2 historical backfills

Implemented. [Configuration and coverage guarantees](docs/adapters.md#etherscan-v2-historical-backfills) · [Paired PostgreSQL and MongoDB replays](benchmarks/replay/README.md#compare-etherscan-v2-with-rpc)

The opt-in adapter uses indexed explorer APIs to reduce block scans and receipt reads on supported chains. The registered JSON-RPC endpoint establishes finality and supplies live data. The local measurements favor sparse calls and address activity. Event discovery requires explicit selection.

- Backfill event monitors with `logs/getLogs` filtered by address, topics and block range. Page through results, split ranges that hit response limits, and verify block hashes and log positions against RPC. [Etherscan log API](https://docs.etherscan.io/api-reference/endpoint/getlogs-address-topics)
- Use `account/txlist` to find candidate transactions for call and address activity monitors. Use `tokentx`, `tokennfttx` and `token1155tx` to find candidate transfer transactions. Fetch canonical receipts for execution status and exact log positions. Use RPC for activity the explorer queries cannot cover, including arbitrary logs and approvals. [Transactions](https://docs.etherscan.io/api-reference/endpoint/txlist) · [ERC-20 transfers](https://docs.etherscan.io/api-reference/endpoint/tokentx) · [ERC-721 transfers](https://docs.etherscan.io/api-reference/endpoint/tokennfttx) · [ERC-1155 transfers](https://docs.etherscan.io/api-reference/endpoint/token1155tx)
- Respect plan quotas and report the source used for each backfill. Resume from the last committed range and fall back to RPC if explorer lag, ambiguous empty responses, or incomplete pages leave coverage uncertain. Advance the cursor only through ranges with established coverage. [Etherscan rate limits](https://docs.etherscan.io/rate-limits)

**Acceptance test.** Compare Etherscan-assisted and RPC-only backfills over the same finalized ranges on both storage backends. Require identical ordered results and contiguous coverage, including repeated transfers within one transaction, pagination boundaries, a restart and RPC fallback. Measure elapsed time, requests to each source, response bytes and API cost across sparse and dense ranges. Enable acceleration for the workloads where it measurably reduces backfill time.

### Select a single source for historical event logs

Planned. Let operators choose the source of truth for historical event logs, starting with Etherscan V2 and JSON-RPC. In Etherscan mode, use its logs directly for the backfill and use the registered RPC endpoint for finality and checkpoint hashes. Document that historical log coverage depends on the selected source's index.

- Validate response shape, target filters, block bounds, log identities and pagination. Accept a documented empty response as coverage for the requested range.
- If a read fails or a page is incomplete, report the source, affected range and reason. Leave the cursor at the last committed range and retry with the same source.

**Acceptance test.** Replay a paginated USDC backfill with an empty range and multiple transfers in one transaction. With Etherscan selected, require zero redundant RPC log reads and the expected ordered results and coverage. Interrupt pagination, restart Parseon and verify that it resumes from the committed cursor without gaps or duplicates.

## Decisions that depend on demand

- **Provisional indexing** requires a measured latency need that finality cannot meet. Keep it opt-in. Test bounded rollback, completed monitors, child membership if enabled, stale page cursors and deep reorg recovery. Deliver only finalized changes by default. A provisional subscriber must receive ordered undo records before replacement results.
- **Internal calls** need a separate trace target with explicit history coverage, trace positions, reverted ancestor handling and a measured RPC budget.
- **Other adapters and packaging** need a named workload. Prioritize a specific destination, cache or deployment environment when operator evidence justifies its maintenance cost.

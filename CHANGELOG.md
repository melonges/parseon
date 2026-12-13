# Changelog

All notable changes to Parseon are documented in this file.

## Unreleased

### Added

- Use [Etherscan V2](docs/adapters.md#etherscan-v2-historical-backfills) for opt-in historical call, address activity and event discovery. Inspect which ranges used the explorer or fell back to RPC and limit shared API usage.
- Filter address activity by execution outcome, address role, native value or a token participant in a single log. Preview the same rules, narrow result pages and look up a transaction by hash. New address activity results and webhooks carry block timestamps.
- Send a signed revision-change webhook in subscription order when a revision is published. Resume an export pinned to the switch boundary and reconcile a receiver's copy with the included reference receiver.
- Provide production Compose configuration, a versioned container image workflow, Prometheus alert rules and a documented compatibility contract.
- Exercise populated v0.9 upgrades and publisher and receiver recovery on both storage backends.

### Changed

- Revise the [roadmap](roadmap.md) after v0.9 to prioritize independent monitor progress, address activity filters and webhook synchronization across revisions. Factory discovery and provisional indexing depend on operator demand.
- Fall back to bounded transaction receipt batches when a source cannot serve whole-block receipts. Report replay costs and result parity against a full receipt scan for sparse and busy address workloads.

### Fixed

- Let independently verified event monitors continue when a receipt needed by a different monitor is missing. A conflicting finalized hash still suspends the chain.
- Restore the verification workflow on Rust 1.100 with Clippy warnings treated as errors.

## 0.9.0 - 2026-12-12

### Added

- Track a wallet or contract with an `address_activity` monitor or named manifest. Results and signed webhooks group top-level activity, emitted logs, and recognized token transfers and approvals by transaction on both storage backends.
- Backfill a known address from a fresh PostgreSQL installation with the README quickstart and its seven-block local RPC fixture.

- Inspect the positions of successfully decoded calls and events rejected by a monitor filter, and compare their identities across rebuilt revisions.
- Record finalized coverage for every committed monitor range, including empty scans. Inspect its boundary hashes, generation and deterministic commit ID through the coverage API.
- Deliver versioned, HMAC-signed webhooks from a transactional outbox with ordered subscription sequences, bounded retention, dead-letter inspection and administrative redrive.
- Import individual ABI fragments or select an overload from a full JSON ABI. Decode zero-input functions, recursive tuples and arrays. Choose strict decoding or quarantine with bounded replay of the original candidate.
- Plan and apply named manifests through the CLI or HTTP, scope ABI revisions to transaction or log positions, and compare shadow replays before publication. A paused monitor can stage a replacement manifest, accept an exact comparison and resume with the same monitor ID and delivery sequence.
- Trial optional SQD finalized event history on Ethereum and Base with contiguous page validation, trailing overlap against RPC and fallback on disagreement or unavailable history.
- Add authenticated management roles, origin controls, scan quotas, liveness and readiness probes, per-chain health and credential-redacted audit logs.
- Add a four-configuration CI matrix and reproducible service-backed benchmarks for replay, failover, backup and restore, deep pagination, receiver outages and comparison with Ponder and rindexer.

- Add an optional, persistent pgAdmin Compose profile with an automatically registered connection to the development PostgreSQL database.
- Apply chain creation, enable/disable, and deletion to running workers without restarting Parseon; deletions stop the worker before removing its data.
- Rotate a chain's RPC endpoint URL in place on the running worker via Alloy's `Http::set_url`, resetting endpoint capability probes while keeping the cached chain ID; sources that cannot rotate restart their worker instead.
- Allow multiple monitors to target the same chain, contract, and function selector or event topic while retaining independent ranges, filters, cursors, and result storage.
- Publish `parseon-core` package metadata (`description`, `keywords`, `categories`) for crates.io discoverability.
- Adopt `rustc-hash`, `parking_lot`, and `arc-swap` in `parseon-core` for faster monitor-target lookups, non-poisoning status locks, and lock-free status snapshots.
- Add `scripts/gen_erpc.py` to regenerate `erpc.yaml` from chainlist.org with the top N mainnet EVM chains by TVL, probe each candidate URL with `eth_getBlockByNumber(["latest", false])`, rank endpoints by chainlist.org's height-then-latency algorithm, and ship the top 5 (Ethereum, Base, BNB, Arbitrum, Ink) as explicit `networks`/`upstreams` ordered best-first with shared failsafe and state-poller defaults.

### Changed

- Process verified event spans in a single transaction and continue productive catch-up immediately. Reserve near-head capacity, share compiled active monitor definitions, and bound prepared work and cache memory by bytes.
- Adapt receipt selection to candidate density and observed cost. Report provider-supplied request credits when configured. Learn RPC log widths, split saturated target groups and reconcile oversized single-block queries against receipts. Explicit indexed-topic equalities can narrow both archive and RPC fetches.
- Return canonical block hashes, transaction indices, generation and sender or emitter on new results. Preserve exact 256-bit range comparisons on both storage adapters.

- Enable pedantic Clippy checks across the workspace and remove comments from tracked Rust sources. Generated Rust API docs now contain signatures without explanatory prose.
- Pin the Compose eRPC image to the `0.1.1` release tag, set a 3 GiB container memory limit with `GOMEMLIMIT=2700MiB`, add `restart: unless-stopped`, and invoke `/erpc-server` explicitly so the distroless image starts correctly.
- Reuse matching RPC data and compatible ABI decoders across overlapping monitor targets before applying each monitor's filter and persisting its own results.
- Isolate ABI decode failures to the affected monitor layout so an incompatible definition cannot stall other monitors on the chain.
- Allow operators to disable the per-worker in-memory block cache by setting `BLOCK_CACHE_SIZE=0`.
- Reuse compiled ABI decoders per monitor snapshot, share cached blocks and monitor definitions, and pass only ordered transaction outcomes through the call-indexing hot path.
- Fetch exact event targets over contiguous finalized block ranges, adaptively split provider-limited log requests, and run independent exact-target groups concurrently.
- Fall back between block, batch, and individual receipt strategies only for incompatible endpoint capabilities instead of amplifying transient RPC failures.
- Cancel startup and polling I/O promptly, finish any atomic commit already in progress, and await every worker before shutting down sinks and the HTTP server.
- Make `FilterContext` `Copy` so the filter evaluator passes it by value without per-branch clones.
- Replace the per-poll monitor index's `std::HashMap` with `FxHashMap` for cheaper per-transaction and per-log target lookups.
- Replace `ChainStatus`'s `RwLock` with lock-free `ArcSwap` snapshots and `RuntimeStatus`'s `std::sync::RwLock` with `parking_lot::RwLock`, removing poison-panic ergonomics.
- Build `SinkBatch` with a linear scan over the small per-block monitors slice instead of allocating a `HashMap` per commit.
- Split `parseon-core`'s `ports.rs` into `ports/{storage,source,cache,telemetry,sink}.rs`, `worker.rs` into `worker/{mod,prepare,commit,tests}.rs`, and move root domain types into `model.rs` so `lib.rs` is a re-export facade.

### Fixed

- Continue catch-up under a small webhook retention limit by publishing the consecutive blocks that fit. A blocked subscription or oversized individual block holds only its own cursor.

- Fence writes by storage lease, monitor generation and expected cursor. Check endpoint rotation and restart against persisted finalized identity and suspend a conflicting chain with its evidence.
- Recover unavailable startup chains and unexpected worker exits while the management listener and healthy chains remain available. Drain work on SIGTERM.

- Keep persisted chain state and live workers ordered during concurrent mutations and startup reconciliation, and reject new worker starts once supervisor shutdown begins.

### Breaking

- The result endpoint returns a watermark and signed keyset cursor with each page. PostgreSQL ABI parameters use ordinal column names, and upgraded rows expose missing historical identity as null.
- Network listeners require administrative credentials and trusted RPC origins. The local quickstart binds Parseon and the development Compose ports to loopback. Webhook deployments require a signing secret and receive version 2 envelopes.

- Return `200 OK` from chain create/update and `204 No Content` from chain delete now that worker changes apply immediately, replacing the `202 Accepted` responses that signaled restart-delayed application.
- Replace the core adapter contracts for executed transactions, per-block log requests, cache ownership, and atomic commits with ordered outcomes, exact ranged log targets, shared immutable blocks, and borrowed commits.
- Change `DecodedValue::Bytes` from `Vec<u8>` to alloy `Bytes` (`Arc<[u8]>`) so decoded values are cheap to clone through the indexing pipeline. Storage adapters bind `value.as_ref()` at the SQL/BSON boundary.

## 0.8.0 - 2026-07-14

### Added

- Compile-time MongoDB storage with retryable transactions, shared document results, canonical API encoding, idempotent indexes, and replica-set enforcement.
- Optional best-effort webhook delivery for non-empty post-commit result batches.
- Docker Compose profiles for a persistent MongoDB development replica set and an eRPC gateway with public discovery and finalized-response memory caching.
- Adapter build, deployment, smoke-check, and webhook contract documentation.

### Changed

- Split optional adapter work across v0.8 and v0.9 and shift later roadmap milestones accordingly.
- Load the worker chain registry once at process startup; chain additions, endpoint updates, and enablement changes affect workers after restart.
- Delete chain data immediately while retiring its in-memory worker and status after restart.
- Select exactly one unified storage implementation at compile time while keeping the in-memory block cache unconditional.
- Accept complete eRPC per-chain routes through the unchanged JSON-RPC chain API instead of adding a redundant Rust source adapter.
- Use driver-default PostgreSQL and MongoDB connection pools.

### Breaking

- Return `202 Accepted` from chain create, update, and delete endpoints to signal restart-delayed worker changes.
- Rename `DATABASE_URL` to `STORAGE_URL`, `DB_WRITE_CONCURRENCY` to `STORAGE_WRITE_CONCURRENCY`, the database commit metric to `parseon_storage_commit_duration_seconds`, and the in-flight `db` stage to `storage` without compatibility aliases.

## 0.7.1 - 2026-07-13

### Changed

- Add repository-wide Rustfmt and curated Rust and Clippy policies with low-noise contributor verification commands.
- Require notable changes to update the unreleased changelog and document major, minor, and patch release preparation.
- Treat `enabled` as the monitor pause/resume control while keeping cursor progress and existing results intact.
- Batch decoded result inserts and covering-monitor cursor updates per atomic block commit, rejecting duplicate result identities transactionally.

### Breaking

- Make monitor definitions immutable after creation; `PATCH /monitors/{id}` now accepts only `enabled` and no longer changes block ranges or triggers reindexing.
- Return concrete block numbers from cursor and monitor next-block calculations instead of optional values.
- Rename autogenerated unnamed ABI parameters from `arg_<index>` to `arg<index>` for newly created monitors, affecting schemas, filter fields, result columns, and result JSON keys.

## 0.7.0 - 2026-07-12

### Added

- Immutable, ABI-aware JSON monitor filters with typed comparisons, boolean
  composition, canonical persistence, and call/event worker evaluation.
- Stateless filter validation and evaluation at `POST /filters/preview`.
- Criterion coverage for filter compilation and bounded call/event evaluation.

### Changed

- Keep successful transactions as the indexing boundary and expose only
  already-available transaction or log metadata to filters.
- Allow monitor creation to omit `start_block` and `end_block`, starting at the chain's current finalized head and continuing live as new finalized blocks arrive.
- Keep human-readable ABI signatures only during monitor creation; persist and
  return the fixed-size function selector or event topic instead.
- Match calls and events through a shared per-poll target index instead of
  scanning every monitor for each transaction and log.

## 0.6.4 - 2026-07-08

### Changed

- Carry chain IDs, block numbers, monitor IDs, addresses, selectors, topics, and transaction hashes as validated unsigned or fixed-size domain types.
- Store monitor addresses, selectors, topics, result transaction hashes, and decoded ABI addresses as binary PostgreSQL values.
- Validate listen addresses, poll intervals, batch sizes, cache capacity, and concurrency limits during configuration parsing.

### Breaking

- Reject negative numeric API values, zero monitor IDs, malformed addresses, and invalid fixed-size hashes during request decoding.
- Reset monitors and dynamic result tables when applying the typed-value migration; registered chains are retained.

## 0.6.3 - 2026-07-07

### Changed

- Replace the mutex-protected LRU block cache with Moka's concurrent cache using its default admission policy and predicate-based cursor eviction.

## 0.6.2 - 2026-07-07

### Added

- Dedicated `parseon-core`, `parseon-rpc`, `parseon-postgres`, `parseon-memory-cache`, and `parseon-server` workspace crates.
- Core application services, commands, views, and repository ports for infrastructure-independent orchestration.

### Changed

- Route HTTP handlers through core application services instead of accessing PostgreSQL repositories directly.
- Keep RPC, PostgreSQL, memory-cache, configuration, HTTP, and telemetry concerns behind explicit adapter boundaries.
- Preserve the existing `parseon` production binary and HTTP API while documenting the workspace architecture.

## 0.6.1 - 2026-07-06

### Added

- Automatic receipt fetching through direct requests, bounded JSON-RPC batches, or `eth_getBlockReceipts`.
- Prometheus-compatible runtime metrics at `GET /metrics` for RPC work, indexing lag, cache access, decoded results, and database commits.
- Per-chain RPC concurrency and receipt batch-size configuration.

### Changed

- Fall back to targeted receipt requests when an endpoint rejects batching or block receipts.
- Learn optional RPC capabilities independently for each registered endpoint until its worker is replaced.

## 0.6.0 - 2026-07-06

### Added

- Bounded concurrent block preparation with configurable per-chain concurrency.
- Process-wide database write backpressure shared by all chain workers.
- A repeatable worker-pipeline benchmark comparing serial and bounded execution.

### Changed

- Prepare blocks concurrently while preserving ascending, atomic block commits so cursors never advance beyond failed work.
- Fetch call data and event logs concurrently for blocks covered by both monitor kinds.

## 0.5.0 - 2026-07-06

### Added

- PostgreSQL-backed chain registry with create, read, update, and delete HTTP APIs.
- A runtime supervisor that reconciles registry changes and runs one isolated finalized-only worker per enabled chain.
- Aggregate per-chain status with starting, running, degraded, and disabled worker states.
- Chain-scoped monitor creation and optional `chain_id` filtering on monitor lists.

### Changed

- Start the HTTP server with an empty chain registry and discover each chain ID from its registered RPC endpoint.
- Scope monitor loading, cursor commits, block caches, source failures, and worker cancellation by chain.
- Keep registered RPC URLs write-only in HTTP responses and runtime diagnostics.
- Destructively reset v0.4 monitors and dynamic result tables for the chain-aware schema.

### Breaking

- Remove the `RPC_URL` CLI/environment setting; chains must be registered through `POST /chains`.
- Require `chain_id` in monitor creation requests and include it in monitor responses.
- Change `GET /status` from one chain object to `{ "mode": "finalized", "chains": [...] }`.

## 0.4.0 - 2026-07-05

### Added

- Finalized, log-native EVM event monitors inferred from `event` ABI signatures.
- Indexed-parameter metadata and decoding, including topic hashes for indexed dynamic values.
- Tagged call and event result responses with minimal transaction/log identity and decoded parameters.

### Changed

- Store results in ID-based `monitor_<id>_results` tables and identify monitors by kind, address, and signature hash.
- Keep result tables focused on decoded ABI values plus transaction hash, block number, and event log index.
- Fetch matching event logs once per block without fetching full blocks or receipts for event-only work.
- Destructively reset v0.3 monitor data and result tables for the new event-aware schema.

### Breaking

- Monitor responses now expose `kind` and exactly one of `selector` or `topic0`; result responses are tagged by kind.
- Result queries no longer expose sender or transaction-status filters.

## 0.3.0 - 2026-07-01

### Added

- Startup validation that requires the configured RPC endpoint to return a finalized head.
- `GET /status` with finalized indexing progress, worker state, latest successful poll time, and latest error.
- Runtime status coverage in router and OpenAPI tests.

### Changed

- Poll the finalized head even when no monitors are active so runtime status remains current.
- Remove chain-ID configuration and discover the single instance's chain ID from its RPC endpoint.
- Document finalized-only consistency as the v0.3 contract and defer provisional indexing and rollback to v0.10.

## 0.2.0 - 2026-06-30

### Added

- Storage-neutral domain models for chains, monitor targets, cursors, decoded calls, and decoded Solidity values.
- `Storage`, `BlockSource`, and chain-aware `BlockCache` adapter traits.
- Pure block scheduling and a service-free worker test seam.
- PostgreSQL, JSON-RPC, and in-memory implementations of the v0.2 adapter contracts.

### Changed

- Replaced the legacy watcher/coordinator structure with monitor, scheduler, indexer, and worker modules.
- Moved SQL value conversion and atomic block persistence behind `PostgresStorage`.
- Separated API response types from PostgreSQL records while preserving the existing HTTP and OpenAPI surface.
- Consolidated ABI parsing, monitor logic, scheduling, indexing, worker orchestration, and adapter ports under `core`.
- Replaced SQL-aware ABI parameter metadata with typed Solidity parameters; PostgreSQL now derives physical column names and types locally.

### Breaking

- Monitor `param_schema` values now contain only `name` and canonical `sol_type`; `sql_kind` and physical `column` fields were removed.
- Existing development monitor data must be reset before running this version.

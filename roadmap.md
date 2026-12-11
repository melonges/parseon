# Parseon Roadmap

Parseon is being built as a small, deterministic EVM indexing core with adapter-based integrations around it. Users should be able to describe the contract calls they care about, run one service, and own the resulting decoded data.

> Terminology: this roadmap follows the naming conventions defined in [`terminology.md`](./terminology.md).

## Architecture direction

Parseon uses a small ports-and-adapters workspace. Core owns domain and application behavior; infrastructure crates implement core ports; the server is the composition root.

```text
parseon-server
├── parseon-core
├── parseon-rpc ──────────> parseon-core
├── parseon-postgres ─────> parseon-core
├── parseon-mongodb ──────> parseon-core
├── parseon-memory-cache ─> parseon-core
└── parseon-webhook-sink ─> parseon-core
```

The core logic should stay independent from a specific database, block source, cache backend, or API surface. Adapters should customize how Parseon reads chain data, stores decoded results, and caches fetched blocks without changing the indexing logic itself.

The stable adapter boundaries are:

```text
Storage / repository ports      -> PostgreSQL or MongoDB implementation
BlockSource port              -> JSON-RPC implementation first
BlockCache port               -> in-memory implementation first
Telemetry port                -> Prometheus implementation in the server
Sink port                     -> optional webhook implementation
```

Core never depends on Axum, SQLx, Reqwest, Prometheus, the server, or adapter crates. Handlers invoke application services and return core-derived views. The production binary remains `parseon`.

Runtime-loaded plugins are intentionally out of scope for early versions. Compile-time adapters with stable Rust traits are enough until actual users prove otherwise.

## v0.1 — Single-chain MVP

Initial development baseline.

- Single-chain EVM indexing.
- Immutable monitor definitions with enable, disable, and delete operations.
- ABI calldata decoding.
- PostgreSQL result storage.
- HTTP API with OpenAPI / Swagger UI.
- Docker-based local development.

## v0.2 — Internal boundaries and adapter traits

Prepare the architecture before adding more moving parts, without slowing development with premature workspace crates.

Status: implemented in v0.2.0.

- Keep Parseon as one binary crate.
- Consolidate domain and indexing behavior under `core`, with cache, RPC, PostgreSQL, and HTTP implementations outside it.
- Introduce domain models for `Chain`, `Monitor`, `Target`, `Cursor`, and `DecodedCall`.
- Introduce a `Storage` trait.
- Introduce a `BlockSource` trait.
- Introduce a `BlockCache` trait.
- Keep PostgreSQL, JSON-RPC, and in-memory cache as first official implementations.
- Allow breaking internal and API schema changes while the project is in early development.
- Defer separate crates until boundaries prove stable.

## v0.3 — Finalized-only consistency and observability

Status: implemented in v0.3.0.

Use the block source's finalized head as a simple, explicit consistency boundary.

- Keep `finalized` as the only indexing mode.
- Probe the finalized head during startup and fail when the block source does not support it.
- Never schedule blocks above the finalized head.
- Expose the finalized head, worker state, latest successful poll, and latest error through `GET /status`.
- Treat all returned monitor results as finalized by contract, without per-row finality fields.
- Document that consistency depends on the configured block source faithfully implementing its finalized-head signal.

## v0.4 — EVM event indexing

Status: implemented in v0.4.0.

- Add finalized, log-native EVM event monitors alongside function-call monitors.
- Infer target kind from flat human-readable ABI signatures.
- Decode non-anonymous events with scalar parameters and preserve indexed metadata.
- Store decoded event parameters with only transaction hash, block number, and log index as result identity.
- Fetch event logs without unnecessary full-block or receipt requests.
- Keep call and event persistence with cursor progress atomic.

## v0.5 — Multi-chain indexing

Status: implemented in v0.5.0.

Run one Parseon instance across multiple EVM chains.

- Add a chain registry.
- Make monitors chain-aware.
- Make monitor targets chain-aware.
- Make result storage chain-aware.
- Run one worker per chain.
- Isolate chain state, errors, cache, and finality settings.
- Persist chain additions, updates, enablement changes, and deletions through the API for the next process startup.

## v0.6 — Parallel execution and performance

Status: implemented across v0.6.0 and v0.6.1.

Scale indexing without duplicating block source work.

- Add bounded concurrent block fetching.
- Add bounded concurrent receipt fetching.
- Reuse fetched blocks across monitors.
- Support RPC batching where available.
- Add optional `eth_getBlockReceipts` support where block sources expose it.
- Add backpressure for block source calls and database writes.
- Expose Prometheus-compatible metrics.

## v0.7 — Runtime monitor filters

Status: implemented in v0.7.0.

Let each monitor decide which successfully decoded results should be stored.

- Add a bounded, versioned JSON AST with boolean composition and typed scalar comparisons.
- Validate filters when monitors are created, persist canonical JSON, and compile it into typed Rust predicates before worker evaluation.
- Filter decoded parameters, block and transaction identity, call sender/receiver, and native event metadata without additional event RPC calls.
- Apply immutable filters consistently to successful calls and events before atomic result persistence.
- Add stateless filter validation and evaluation through `POST /filters/preview`.
- Benchmark compilation and call/event evaluation under bounded parallel execution.

Future filter-language work can add a textual expression frontend, arithmetic,
composite ABI values, table-state references, SQL compilation, and a typed map
stage while reusing the versioned source-to-typed-IR boundary introduced here.

## v0.8 — Optional adapters I

Expand the ecosystem around the core after internal traits are stable.

Status: implemented in v0.8.0.

- Add a compile-time MongoDB storage adapter for document-oriented decoded results.
- Add a compile-time best-effort webhook sink adapter.
- Support full per-chain eRPC gateway URLs through the existing JSON-RPC adapter and chain API.
- Include development Compose profiles for a MongoDB replica set and public-discovery eRPC gateway.
- Keep the in-memory block cache unconditional.

## Finalized backfill and delivery

The [improvement plan](IMPROVEMENT_PLAN.md) defines the workloads and release gates. The [replay report](benchmarks/replay/README.md) records measured performance, raw operator-facing results and the conditions of each trial.

- PostgreSQL and MongoDB publish contiguous, hash-anchored spans using fenced writer leases. A historical monitor can catch up while another follows finality.
- Operators can plan and apply manifests, inspect coverage and decoder dispositions, query pinned results, publish a reviewed revision and redrive an ordered webhook. The verification matrix exercises both backends with and without delivery.
- Ethereum and Base have an opt-in SQD event adapter. Registered RPC remains the finality authority. The support table records the historical ranges, replies and fallback behavior used in the public trials.
- The next decision requires three independent operator trials and a multi-day soak on the chosen workload. Prioritize factory discovery or opt-in provisional indexing from that evidence. Provisional factory support requires rollback of child memberships. Trace targets and versioned projections depend on a demonstrated workload.

Evaluate Redis when measured cross-worker reads justify it. Kafka and ClickHouse depend on the outbox contract. GraphQL depends on demand for versioned entities. Helm depends on a demonstrated fenced failover.

## v0.9 — Address activity

Register a wallet or contract and backfill its finalized transactions from the README fixture. Each matching transaction includes its top-level roles and ordered matching logs. The PostgreSQL and MongoDB replays check shared receipts, retry after a missing receipt, restart, pagination, revision publication, and signed delivery identities. Internal execution traces remain a future capability.

## v0.11 — Crate split evaluation

Status: implemented ahead of schedule.

- Extract `parseon-core`, `parseon-server`, `parseon-rpc`, `parseon-postgres`, and `parseon-memory-cache`.
- Keep domain and application behavior in core.
- Keep adapter dependency trees outside core.
- Preserve one production `parseon` binary.

## v0.12 — Provisional indexing and rollback engine

Add near-head indexing only together with the machinery required to make it correct.

- Add confirmation-depth and near-head provisional indexing.
- Store a canonical block metadata ledger with block number, hash, parent hash, timestamp, and finality status.
- Detect reorgs by comparing parent and canonical hashes.
- Atomically remove orphaned results, rewind all affected cursors including completed monitors, and replay the canonical branch.
- Promote provisional data to finalized as the block source's finalized head advances.
- Fail closed when no common ancestor exists within retained rollback history.
- Add API finality filtering and explicit `provisional`, `finalized`, and `reorged` states.

## v1.0 — Production self-hosted Parseon

The 1.0 decision remains open pending operational experience from independent deployments and a multi-day soak.

- Stable database schema.
- Stable HTTP API.
- Documented consistency model.
- Multi-chain support.
- Reorg-safe indexing.
- Production Docker image.
- Production Docker Compose example.
- Helm chart.
- Prometheus / Grafana dashboards.
- Backup and restore documentation.
- Upgrade and migration guide.

## Pilot and release evidence

Use the [replay harness](benchmarks/replay/README.md) for reproducible local comparisons. Capture reference workloads, independent operator outcomes and source costs before publishing comparative product claims.

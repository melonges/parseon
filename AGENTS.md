# AGENTS.md

## Build & test

- `rtk cargo fmt --all -- --check` — verify the repository's stable Rustfmt policy.
- `rtk cargo clippy -q --workspace --all-targets --no-default-features --features postgres-storage --message-format=short -- -D warnings`
- `rtk cargo clippy -q --workspace --all-targets --no-default-features --features postgres-storage,webhook-sink --message-format=short -- -D warnings`
- `rtk cargo clippy -q --workspace --all-targets --no-default-features --features mongodb-storage --message-format=short -- -D warnings`
- `rtk cargo clippy -q --workspace --all-targets --no-default-features --features mongodb-storage,webhook-sink --message-format=short -- -D warnings`
- Run the same four feature combinations with `rtk cargo test -q --workspace ... --message-format=short` for service-free unit, webhook, and HTTP router tests.
- Build `parseon-server` in release mode with the same four feature combinations; the binary is `target/release/parseon`.
- `rtk cargo test -p parseon-mongodb compose_crud -- --ignored --nocapture` — optional MongoDB replica-set integration coverage after starting its Compose profile.
- Agents may run all verification commands. Prefer Cargo's `-q` flag to suppress successful compilation progress while preserving diagnostics and test failures.
- The verification workflow runs format, lint, tests, release builds and database-backed replay. Run the same feature matrix before handing off changes.

## Rust source policy

- Keep tracked Rust files free of comments, including Rustdoc. This applies to tests and benchmarks too. Put explanatory prose in Markdown, CLI help in Clap attributes, and OpenAPI field descriptions in Utoipa schema builders.
- The workspace enables Clippy's pedantic group with exemptions for `missing_errors_doc` and `missing_panics_doc`. For intentional behavior or a public contract that conflicts with a lint, use a narrowly scoped `#[expect(..., reason = "...")]`.

## Git commits

- Use Conventional Commits: `<type>[optional scope][!]: <description>`.
- Keep the description imperative, lowercase, and concise; use `!` only for intentional breaking changes.
- Prefer one coherent change per commit. Common types are `feat`, `fix`, `refactor`, `docs`, `test`, `build`, and `chore`.

## Changelog

- Maintain `CHANGELOG.md` for every notable user-, operator-, API-, architecture-, performance-, or contributor-facing change.
- Add entries under `Unreleased` in the same change; do not create a version or release date unless explicitly requested.
- Use applicable `Added`, `Changed`, `Fixed`, and `Breaking` headings and describe outcomes rather than implementation details.
- Keep each entry concise and independently understandable. Omit formatting-only changes and incidental maintenance with no meaningful impact.

## Releases

- Support major, minor, and patch releases according to Semantic Versioning: breaking changes require a major bump, backward-compatible features a minor bump, and backward-compatible fixes a patch bump.
- Before `1.0.0`, use a minor bump for breaking changes and a patch bump for backward-compatible changes, consistent with Parseon's existing `0.x` release history.
- When explicitly asked to prepare a release, update the workspace version and `Cargo.lock`, move `Unreleased` entries under `## <version> - <YYYY-MM-DD>`, and leave a fresh empty `Unreleased` section.
- Use `chore(release): prepare v<version>` for the release commit. Do not publish, tag, push, or create a GitHub release unless explicitly requested.

## Development stage

- Parseon is in an early stage of development. Breaking changes are allowed when they improve the design.
- Do not preserve legacy APIs, compatibility layers, deprecated paths, or transitional code unless explicitly requested.
- Update all affected code, tests, docs, examples, and migrations together so the repository represents only the current design.

## Running Parseon

1. `docker compose up -d` — starts PostgreSQL 16 on `localhost:5432`; `docker compose --profile pgadmin up -d` also starts the preconfigured pgAdmin UI on `http://localhost:5050`; `docker compose --profile mongodb --profile erpc up -d` also starts the MongoDB replica set and eRPC gateway.
2. `cp .env.example .env` — `.env` is gitignored; loaded via `dotenvy` + clap env vars.
3. Run the Parseon app on the host. Its default `STORAGE_URL` connects to the
   Compose PostgreSQL instance.
4. Register RPC endpoints with `POST /chains`. Parseon discovers and stores each endpoint's chain ID and starts an enabled chain's worker immediately.
5. Chain registry changes apply without a restart: `PATCH /chains/{chain_id}` starts/stops workers on enable toggles and rotates the RPC URL in place, and `DELETE /chains/{chain_id}` stops the worker before removing its data.

PostgreSQL data is retained in the `pgdata` named volume. Check database logs
with `docker compose logs -f postgres`. The Dockerfile remains available for
building a standalone production image with `docker build -t parseon .`. Select
other adapters with `--build-arg PARSEON_FEATURES=mongodb-storage,webhook-sink`.

Default `HTTP_LISTEN=127.0.0.1:8080`. Network binds require `ADMIN_TOKEN` and `RPC_ALLOWED_ORIGINS`. Override the listen address if the port is
taken (e.g. `HTTP_LISTEN=127.0.0.1:8081`). Both storage drivers use pool defaults.
MongoDB builds accept `STORAGE_DATABASE=parseon`; webhook builds require `WEBHOOK_URL` and `WEBHOOK_SECRET`.

Swagger UI is served at `/swagger-ui/`; the generated OpenAPI document is at
`/api-docs/openapi.json`.
Prometheus-compatible metrics are served at `/metrics`.

The chain API validates each RPC endpoint's chain ID and `finalized` tag before
registration. The supervisor runs one finalized-only worker per enabled chain.
Base's public endpoint is rate-limited; register a private endpoint for sustained workloads.
Complete eRPC routes such as `http://localhost:4000/main/evm/8453` are registered
through the same API. See `docs/adapters.md`.

### sqlx migrations are embedded at compile time

`parseon-postgres/src/pool.rs` uses `sqlx::migrate!("./src/migrations")` which embeds migration SQL into the binary at build time. **Editing a migration file has no effect without `cargo build`.** The running binary will not see the change.

### Modifying an applied migration breaks startup

sqlx stores checksums in `_sqlx_migrations`. If you edit an already-applied migration, the app refuses to start: `migration was previously applied but has been modified`.

To reset the schema during development:
```sql
DROP TABLE IF EXISTS transactions, monitors, chains CASCADE;
DELETE FROM _sqlx_migrations;
```
Then rebuild and restart.

### axum 0.8 route syntax

Path captures use `{param}`, not `:param` (the latter panics at startup with "Path segments must not start with `:`").

## Terminology

Follow `terminology.md` for new code, API names, docs, and roadmap updates.

Preferred project vocabulary:

- Use **Monitor**, not **Watcher**, for the user-defined indexing rule.
- Use **Target** for the chain/address/selector/signature matched by a monitor.
- Use **Filter** for optional post-decode conditions.
- Use **Cursor** for per-monitor indexing progress.
- Use **BlockSource**, not generic **Provider**, for core chain-data abstractions.
- Use **Storage** for primary persisted state and queryable decoded results.
- Use **Cache** for temporary block/receipt caching.
- Use **Worker** for a runtime indexing task, usually one per chain.
- Use **DecodedCall** and **DecodedEvent** in core, **ResultRecord** in storage, and **MonitorResult** in API responses.
- Use **Adapter**, not **Plugin**, until there is a real need for runtime-loaded extensions.
- Use **Sink** for optional output destinations such as Kafka, webhooks, files, or ClickHouse.

Some implementation files may still use library-specific provider terminology internally. New core abstractions should use the terminology above.

## Architecture

```text
parseon-server
├── parseon-core
├── parseon-rpc ──────────> parseon-core
├── parseon-postgres ─────> parseon-core
├── parseon-mongodb ──────> parseon-core
├── parseon-memory-cache ─> parseon-core
└── parseon-webhook-sink ─> parseon-core
```

- `parseon-core`: domain models, ABI decoding, commands, views, application services, workers, supervisor, and ports.
- `parseon-rpc`: Alloy JSON-RPC `BlockSource` adapter with in-place RPC URL rotation, receipt batching, and log fetching.
- `parseon-postgres`: SQLx repositories, dynamic result tables, migrations, and atomic block commits.
- `parseon-mongodb`: transactional MongoDB repositories, shared results collection, BSON conversion, and indexes.
- `parseon-memory-cache`: chain-aware LRU `BlockCache` and per-worker factory.
- `parseon-webhook-sink`: signed at-least-once delivery from the transactional outbox.
- `parseon-server`: grouped CLI/env configuration, Axum/OpenAPI, Prometheus telemetry, and dependency wiring.

Core must not depend on the server or any adapter crate. HTTP handlers call core application services and serialize core-derived views; adapters implement core ports.

## Key design decisions

- **Hot-applied chain registry**: Each enabled chain gets one isolated worker, source, cache, cancellation token, and status record. The supervisor applies the persisted registry snapshot at startup; afterwards its `SupervisorHandle` applies creation, enable/disable, RPC URL rotation, and deletion without a restart. URL changes rotate the running source in place via Alloy's `Http::set_url` (falling back to a worker restart when a source cannot rotate), and deletions stop the worker before removing its data.
- **Direct RPC endpoints**: Registered endpoints determine their EIP-155 chain IDs and must support the `finalized` block tag.
- **Write-only RPC URLs**: Provider endpoints are persisted for workers but never returned or logged.
- **Database-backed monitor state**: The worker reloads monitors each poll; no in-memory registry can retain stale cursors.
- **Immutable monitor definitions**: A monitor's chain, target, block range, and filter are fixed at creation. Only `enabled` is user-mutable for pause/resume; workers own cursor and completion state.
- **`poll_interval_ms` is a global config param** (env `POLL_INTERVAL_MS`). `batch_size` is global (env `DEFAULT_BATCH_SIZE`).
- **Bounded indexing**: `BLOCK_CONCURRENCY` and `RPC_REQUEST_CONCURRENCY` apply per chain; `STORAGE_WRITE_CONCURRENCY` limits atomic commits across the process; `RPC_BATCH_SIZE` controls targeted receipt batches.
- **Chain-scoped monitors**: Each monitor belongs to one immutable registered chain; identical targets may exist on different chains.
- **Per-monitor dynamic tables**: each monitor gets a `monitor_<id>_results` table containing minimal result identity and decoded ABI parameter columns. PostgreSQL column names and types are derived inside `parseon-postgres/src/dyn_table.rs`; they are not part of the core ABI model.
- **Monitors use a surrogate `BIGSERIAL id`** for REST endpoints (`/monitors/{id}`) and result-table names.
- **Atomic block persistence**: decoded call/event rows and all covering monitor cursors commit in one selected-storage transaction.
- **Selected storage**: exactly one of `postgres-storage` or `mongodb-storage` is compiled; PostgreSQL is the default.
- **Transactional outbox**: webhook builds enqueue non-empty deliveries atomically with results and cursor hashes. Dispatchers use fenced leases and subscription sequences.

## Roadmap

See `roadmap.md`.

<p align="center">
  <img width="128" height="128" src="https://github.com/user-attachments/assets/c7c2198d-0be3-42c4-ba22-aa4f6d7e7e84" alt="Parseon logo" />
</p>

<h1 align="center">Parseon</h1>

<p align="center">
  <strong>Turn EVM calldata into queryable data</strong><br />
  Parseon is a small, self-hosted multi-chain EVM indexer built in Rust
</p>

<p align="center">
  <img alt="Early development" src="https://img.shields.io/badge/status-early_development-151515?style=flat-square" />
  <img alt="Rust" src="https://img.shields.io/badge/Rust-151515?style=flat-square&logo=rust&logoColor=white" />
  <img alt="EVM" src="https://img.shields.io/badge/EVM-151515?style=flat-square&logo=ethereum&logoColor=white" />
</p>

> [!WARNING]
> **Parseon is in early development.** Only suitable for use by developers.

## The direction

Parseon is being built to make focused onchain indexing simple: describe the calls and events you care about, run one service, and own the resulting data.

The project is moving quickly. Issues, ideas, and early contributions are welcome.

See the [roadmap](./roadmap.md) for planned milestones, the [terminology guide](./terminology.md) for domain language, and the [changelog](./CHANGELOG.md) for completed work.

## Quickstart — track an address

From the repository root, use stable Rust, Docker Compose, Python 3, curl, and jq. The local fixture has chain ID `31337` and seven finalized blocks. In the first terminal, start a dedicated PostgreSQL database and the fixture.

```sh
docker compose -p parseon-quickstart up -d --wait postgres
python3 -B benchmarks/replay/address_fixture.py
```

In a second terminal, start the default PostgreSQL build.

```sh
STORAGE_URL=postgres://postgres:postgres@127.0.0.1:5432/parseon \
HTTP_LISTEN=127.0.0.1:8080 cargo run -q --release -p parseon-server
```

In a third terminal, register the endpoint and backfill the fixture address. Both ends of the block range are inclusive.

```sh
api=http://127.0.0.1:8080
curl -fsS --json '{"rpc_url":"http://127.0.0.1:18545"}' "$api/chains" | jq .chain_id
id=$(curl -fsS --json '{"kind":"address_activity","chain_id":31337,"address":"0x1111111111111111111111111111111111111111","start_block":1,"end_block":7}' "$api/monitors" | jq -er .id)
curl -fsS "$api/monitors/$id" | jq '{cursor, cursor_hash, end_block, completed}'
```

Repeat the last command until `cursor` is `7` and `completed` is `true`. The range contains six matching transactions. Fetch the newest one.

```sh
curl -fsS "$api/monitors/$id/results?limit=1" | jq '.results[0]'
```

```json
{
  "kind": "address_activity",
  "from": "0x2222222222222222222222222222222222222222",
  "to": "0x1111111111111111111111111111111111111111",
  "value_wei": "42",
  "succeeded": true,
  "roles": ["recipient"],
  "logs": [],
  "tx_hash": "0x21b8532d57997dc3a2a9a7417347fbab5efbea6c261e992e07dd95b3b1c65baa",
  "block_number": 7,
  "block_timestamp": 1700000007,
  "block_hash": "0xedbbffe974ae271801e25c2e62818a1ebd091c292de0a40358970c7d90509236",
  "transaction_index": 0,
  "generation": 0
}
```

Pass the page's `next_cursor` as `cursor` to read older transactions at the same watermark. Block 2 contains a self-transfer with three matching logs in one result. Restarting Parseon with the same database preserves the monitor ID, results, and cursor.

**Using a real chain.** Supply your RPC endpoint in `POST /chains`, then use its returned `chain_id` and your wallet or contract `address` in `POST /monitors`. Set `start_block` to the earliest height you want scanned. Omitting it starts at the current finalized head. Omit `end_block` to keep following new finalized blocks. The endpoint must serve the requested blocks and their receipts with execution status. Address activity covers top-level transactions, successful contract creation, emitted logs, and recognized token participants. Internal execution traces are outside this release.

**Reading progress.** For a bounded scan, `completed: true`, a cursor at the end block, and an empty unfiltered results page mean the scan found zero matching transactions. When receipts are unavailable, the cursor stays before the affected block. Inspect `GET /status` for the chain's `blocked_ranges` and `last_error`, and `GET /monitors/{id}/coverage` for committed ranges. The worker retries automatically.

## Adapters

Parseon supports compile-time PostgreSQL or MongoDB storage, direct JSON-RPC endpoints including full eRPC gateway routes, a configurable in-memory block cache, and an optional transactional webhook outbox with signed, ordered retries.

For sparse historical calls and address activity, set `ETHERSCAN_API_KEY` and allowlist chain IDs in `ETHERSCAN_CHAINS`. The [Etherscan V2 adapter](./docs/adapters.md#etherscan-v2-historical-backfills) discovers candidate blocks. The registered RPC endpoint provides finality, canonical transactions, receipts and live indexing. Historical events have a separate opt-in.

```text
parseon-server
├── parseon-core
├── parseon-rpc ─────────────> parseon-core
├── parseon-postgres ────────> parseon-core
├── parseon-mongodb ─────────> parseon-core
├── parseon-memory-cache ────> parseon-core
└── parseon-webhook-sink ────> parseon-core
```

Start PostgreSQL with `docker compose up -d`, or include its preconfigured pgAdmin UI with `docker compose --profile pgadmin up -d`. pgAdmin is then available at [http://localhost:5050](http://localhost:5050) using `admin@parseon.dev` / `admin`; the `parseon` database connection is registered automatically. Override the development login or port with `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD`, and `PGADMIN_PORT`.

Start the MongoDB development replica set and eRPC gateway with `docker compose --profile mongodb --profile erpc up -d`. Configure the selected backend through `STORAGE_URL`, then register direct RPC or complete eRPC URLs through `POST /chains`.

See [adapter configuration and guarantees](./docs/adapters.md) for feature builds, MongoDB requirements, eRPC smoke checks, the webhook JSON contract, and Compose profiles.

## Operations

The local quickstart listens on `127.0.0.1:8080`. Keep that address for unauthenticated development. To give other users access, configure the three management roles, RPC origins and a TLS reverse proxy. [Deployment guide](./docs/operations.md)

Client integrations can rely on the documented HTTP API, manifest, pagination, webhook and PostgreSQL read contracts. [Compatibility guide](./docs/compatibility.md)

Use the local operator trial to add a historical monitor while another follows finality, review a changed filter and recover a rejected delivery. The fixture supplies the RPC, receiver and disposable database. [Run the operator trial](./benchmarks/replay/OPERATOR_TRIAL.md)

See the replay measurements for sparse history, query pagination, real-chain agreement, two-process failover and a pinned event-to-PostgreSQL comparison. [Reproduce the benchmarks](./benchmarks/replay/README.md)

## License

Licensed under either the [Apache License, Version 2.0](./LICENSE-APACHE) or the [MIT license](./LICENSE-MIT), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in Parseon by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

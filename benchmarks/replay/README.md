# Replaying finalized indexing

Run these fixtures against a release binary on Linux with Python 3.11 or later and Docker. Each run starts a private, disposable PostgreSQL 16 or MongoDB 8 replica set, registers monitors through HTTP and reads the resulting output. Only the public archive trial needs internet access after dependencies and database images are available.

## Replay the address quickstart

```sh
cargo build --locked --release -p parseon-server --features webhook-sink
python3 -B benchmarks/replay/address_activity.py --storage postgres --binary target/release/parseon --webhook
```

For MongoDB, build with `--no-default-features --features mongodb-storage,webhook-sink` and pass `--storage mongodb`. The replay verifies the README result and holds one receipt back while an overlapping event monitor publishes before and after a restart. The two address cursors wait until their receipt history returns. Clean rebuilds verify the recovered address and event outputs. A second fixture checks the same activity rule in previews, paginated results, a replacement revision and signed deliveries. It covers self-transfers, reverted native value and a transaction that approves one token and receives another. The verification workflow compares the canonical outputs across backends.

## Measure address activity

```sh
cargo build --locked --release -p parseon-server --no-default-features --features postgres-storage
python3 -B benchmarks/replay/address_benchmark.py --storage postgres --binary target/release/parseon
```

Replace `postgres` with `mongodb` in both commands for the other adapter. The four profiles follow one or eight addresses through the same deterministic finalized data. The sparse history has eight transactions at every eighth height. The busy history has 24 transactions per height, including activity unrelated to any monitor. The endpoint omits whole-block receipts by default to exercise bounded transaction receipt batches. Pass `--block-receipts` to enable that RPC method. An independent scan reads every full block and receipt and checks each result field, including transaction position, status, timestamp and ordered log contents. The same profile should have the same digest on both stores.

Catch-up is timed from enabling a prepared chain through observing all historical cursors at its initial finalized head. The 12 live samples time each newly finalized height until its result is visible through HTTP for every address. RPC counts and JSON body bytes are measured during each phase. The measurements use loopback traffic, fresh databases, a 100 ms poll interval and synthetic finality.

| Storage | History | Addresses | Catch-up requests | Catch-up response bytes | Catch-up seconds | Live p95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | Sparse | 1 | 312 | 628,255 | 1.91 | 160 |
| PostgreSQL | Sparse | 8 | 296 | 601,264 | 0.97 | 136 |
| PostgreSQL | Busy | 1 | 546 | 6,722,352 | 1.47 | 135 |
| PostgreSQL | Busy | 8 | 543 | 6,716,082 | 1.23 | 135 |
| MongoDB | Sparse | 1 | 310 | 623,758 | 1.73 | 192 |
| MongoDB | Sparse | 8 | 332 | 661,432 | 3.58 | 185 |
| MongoDB | Busy | 1 | 557 | 6,759,327 | 2.29 | 230 |
| MongoDB | Busy | 8 | 578 | 6,821,197 | 3.88 | 264 |

Both stores matched the independent scan in every profile and produced identical result digests. The measurements cover 128 historical heights and 12 live heights per profile on a shared local host. The record for each run includes transport requests, JSON-RPC elements and all live samples. [PostgreSQL](measurements/address-benchmark-postgres.json) · [MongoDB](measurements/address-benchmark-mongodb.json)

## Compare Etherscan V2 with RPC

```sh
cargo build --locked --release -p parseon-server --no-default-features --features postgres-storage
python3 -B benchmarks/replay/etherscan.py --storage postgres --binary target/release/parseon \
  --heights 512 --latency-ms 6 --requests-per-second 3 --rpc-price 0 --etherscan-price 0
```

Replace `postgres` with `mongodb` in both commands for the other storage adapter. The local fixture runs the same finalized history with RPC alone and with [Etherscan discovery](../../docs/adapters.md#etherscan-v2-historical-backfills). It checks every coverage boundary and compares full ordered exports and their transaction and log positions. One unrelated transaction appears at every height. A repeated ERC-20 transfer, approval, arbitrary emission, revert, ERC-721 transfer and ERC-1155 transfer occur at six heights per 32 blocks in sparse history and at every height in dense history.

The table gives elapsed seconds from chain enablement to observed completion. Each pair shows **RPC only → explorer enabled**. These are single runs on a shared host with a simulated 6 ms delay per method or explorer request and a three-request-per-second explorer budget. The local endpoints charged zero. Set both price flags to your marginal costs in the same currency to estimate cost per run. Each explorer request uses one quota unit. The raw reports include JSON-RPC method counts, HTTP request counts, response bytes, source selections and cost by profile. [PostgreSQL report](measurements/etherscan-postgres.json) · [MongoDB report](measurements/etherscan-mongodb.json)

| History | Target | PostgreSQL seconds | MongoDB seconds | Explorer requests per store |
| --- | --- | ---: | ---: | ---: |
| Sparse | Call | 4.12 → 2.18 | 5.16 → 1.54 | 3 |
| Sparse | Address activity | 4.82 → 3.34 | 5.99 → 3.21 | 6 |
| Sparse | Event | 0.17 → 0.61 | 0.18 → 0.62 | 2 |
| Dense | Call | 6.21 → 7.31 | 10.68 → 12.95 | 5 |
| Dense | Address activity | 5.68 → 7.51 | 12.78 → 13.86 | 7 |
| Dense | Event | 3.88 → 4.63 | 3.67 → 4.30 | 3 |

Sparse call and address scans saved time on both stores. The dense transaction profiles paid for discovery before reverting to a full scan. Ranged RPC logs were faster in both event profiles. Keep event discovery off unless measurements on your endpoint favor it.

The mixed replay covers 320 heights in five spans with three-row explorer pages. It interrupts the second span, restarts from the committed cursor at 64, splits a limited query and exercises RPC fallback for ambiguous empties, a wrong log index, a missing transaction and explorer lag. Both stores returned identical digests for every profile, including all 90 mixed results. A separate live run advances finality from 63 to 69 with the latest block 256 heights ahead and requires zero explorer requests.

## Replay the sparse backfill

```sh
cargo build --locked --release -p parseon-server --no-default-features --features postgres-storage,webhook-sink
python3 -B benchmarks/replay/run.py --binary target/release/parseon --storage postgres \
  --heights 100000 --stride 1000 --batch-size 1000 --poll-ms 100 --webhook --test-redrive --restore
```

Replace both occurrences of `postgres` with `mongodb` for the other adapter. Omit the batch and poll options for a default-settings run. The webhook drill returns HTTP 422 to the first delivery, checks the blocked subscription, stops the process, restores its database under another name and redrives the same ID. It verifies the complete coverage ledger, watermark, result page and all signed acknowledgements.

To rebuild the reference binary in a fresh directory, extract commit `46edebd` with `git archive`, then build with the same Cargo command. Point the current harness at that binary and use `--webhook` alone. The reference result API uses offsets. The table uses the release builds with the small-retention fix for the current results.

| Storage and build | Heights | Matches | Poll and batch | Elapsed | Indexing transactions |
| --- | ---: | ---: | --- | ---: | ---: |
| PostgreSQL at `46edebd` | 100 | 10 | defaults | 20.25 s | 100 |
| PostgreSQL at `46edebd` | 5,000 | 5 | defaults | 1,029.23 s | 5,000 |
| PostgreSQL current | 5,000 | 5 | defaults | 4.05 s | 6 |
| PostgreSQL current | 100,000 | 100 | defaults | 4.06 s | 99 |
| MongoDB current | 100,000 | 100 | defaults | 6.08 s | 99 |
| PostgreSQL at `46edebd` | 100,000 | 100 | 100 ms / 1,000 | 221.01 s | 100,000 |
| PostgreSQL current | 100,000 | 100 | 100 ms / 1,000 | 2.92 s | 101 |
| MongoDB current | 100,000 | 100 | 100 ms / 1,000 | 3.00 s | 101 |

On the tuned PostgreSQL corpus, the current binary processed the same history 76× faster and used 101 indexing transactions instead of 100,000. All 100,000-height runs returned the same SHA-256 digest, `8357ff8eb3341dcc2e0e2256d9f11c638c0126d12d55c6539cd46d591d26017c`. Every generated height has a deterministic header. The independent oracle traverses full blocks and all receipts and decodes each Transfer. Indexing time begins immediately before monitor registration and ends when its completed cursor becomes visible through HTTP. The reference uses its original best-effort sink. The current runs also restored the database and verified all 100 acknowledgements. [Reference](measurements/baseline-sparse-pg.json) · [Current PostgreSQL](measurements/final-sparse-postgres-tuned.json) · [Current MongoDB](measurements/final-sparse-mongodb-tuned.json)

The 5,000-height default runs used identical match density and an accepting webhook throughout. Both returned and delivered the same five transfers. The full 100,000 heights at the reference defaults would require about 5.6 hours of polling delays. The largest timed reference-default sample was 5,000 heights. Earlier development builds completed the tuned 100,000-height run in 2.47 s on PostgreSQL and 2.91 s on MongoDB on the same shared host. [5,000-height reference](measurements/default-5000-baseline.json) · [5,000-height current](measurements/default-5000-postgres.json) · [Current PostgreSQL defaults](measurements/final-sparse-postgres-default.json) · [Current MongoDB defaults](measurements/final-sparse-mongodb-default.json) · [Earlier PostgreSQL](measurements/sparse-postgres.json) · [Earlier MongoDB](measurements/sparse-mongodb.json)

A second paired run with an accepting webhook throughout measured 481.37 s on the reference and 1.93 s on the new binary. The historical scan used 100,000 and 101 indexing transactions respectively. PostgreSQL CPU time fell from 30.91 to 0.32 seconds. Additional requests for header and transaction identity validation increased JSON-RPC response bytes from 220,035 to 627,962. [Paired reference](measurements/paired-baseline.json) · [Paired new binary](measurements/paired-postgres.json)

The local host was an AMD Ryzen 7 5700G with 8 physical cores, 16 threads, 27.3 GiB usable RAM and local Samsung 970 EVO Plus NVMe. The tests used default database durability, loopback HTTP, cold databases and shared host resources. PostgreSQL had fsync and synchronous commits enabled. The competitor fixture times a separate workload, starting at process launch and ending at observation of 50 durable rows in PostgreSQL. All 30 verification runs on December 10 returned the expected 50 rows. The comparison also preserves the 40 development measurements from December 9 UTC. rindexer was fastest in both configurations. [Versions, settings, medians, ranges and raw trials](competitors/README.md)

## Coverage and failure drills

The earlier verification matrix recorded 140 service-free tests per storage and webhook pairing alongside format, lint and release builds. The post-v0.9 matrix passed 148 service-free tests per pairing. Separate runs exercised transactions, startup recovery, failover and upgrades on real databases. [Earlier build hashes and checks](measurements/verification-matrix.json)

| Fixture | What it verifies |
| --- | --- |
| `fencing.py --storage postgres` or `mongodb` | Runs the service-backed Rust tests against a fresh database. Exercises generation checks, expired writers, stale empty commits, persisted branch evidence and duplicate publication attempts. |
| `commit_ack.py --binary BIN --storage ADAPTER` | Drops the database’s successful commit reply for the first indexing transaction. Checks the deterministic commit ID directly in storage, observes the publisher’s recovery and verifies every decoded identity and covered height. [PostgreSQL](measurements/commit-ack-postgres.json) · [MongoDB](measurements/commit-ack-mongodb.json) |
| `startup.py --binary BIN --storage ADAPTER` | Seeds two chains, restarts with one startup probe held open, observes readiness and healthy-chain publication, then fails the probe and restores the endpoint. Verifies automatic recovery of every height on the same server process. [PostgreSQL](measurements/startup-postgres.json) · [MongoDB](measurements/startup-mongodb.json) |
| `failover.py --binary BIN --storage ADAPTER` | Freezes the writer during a fetch, starts a second process, waits for natural lease expiry, resumes the old writer and checks every range. Also covers pause mid-fetch, quarantine and successful top-level calls following contract creation. |
| `dense_calls.py --binary BIN --storage ADAPTER` | Replays 512 blocks of 64 transactions each on a single call monitor. Reads every full block and receipt independently, decodes both ABI words, and compares each published field and original transaction position. Records observed receipt strategies, transport bytes, CPU, RSS and database growth. |
| `abi_replay.py --binary BIN --storage ADAPTER` | Replays committed Foundry-generated encodings for ERC-1155, a tuple router call and an indexed composite. Compares typed values, exact 256-bit integers, malformed candidates and scoped topics on the HTTP API. |
| `manifest.py --binary BIN --storage ADAPTER` | Tests authenticated planning, concurrent apply, shadow comparison, atomic publication, invalidated tokens, exact numeric filters, same-transaction ABI activation and graceful shutdown. Add `--webhook` to check shadow delivery suppression. |
| `upgrade.py --old-binary V080 --binary BIN --storage ADAPTER` | Starts a real v0.8.0 binary, saves original call and event exports, then upgrades the populated database and checks rebuild parity and fork recovery. CI builds the pinned v0.8.0 executable for each adapter and compares both upgraded stores. |
| `upgrade_activity.py --old-binary V090 --binary BIN --storage ADAPTER` | Runs the v0.9.0 webhook build, publishes an active activity revision, and upgrades with five deliveries pending. Backs up both the indexer and its SQLite receiver, restores them, deduplicates the replay of the second delivery and continues through height 8. CI compares result digests, cursor hashes and delivery sequences across both stores. [PostgreSQL](measurements/upgrade-activity-postgres.json) · [MongoDB](measurements/upgrade-activity-mongodb.json) |
| `publication.py --binary BIN --storage ADAPTER --webhook` | Publishes verified revisions at heights 4 and 8, then switches to a changed filter at height 12. Checks 17 ordered deliveries, including all three switches. Interrupts the receiver during its pinned export, restarts it after publication reaches 14, and verifies that the final copy contains exactly blocks 5–14 while the previous revision remains readable. |
| `mixed.py --binary BIN --storage ADAPTER --samples 25 --poll-ms 100` | Observes finalized head updates independently while the historical RPC is unavailable. Checks every live hash and measures durable publication lag, then releases the history backlog. |
| `planner.py` | Measures the interval planner with 10,000 overlapping or disjoint monitors covering 100,000 heights each. The recorded debug process peaked below 15 MiB in both cases. |
| `worker_memory.py --binary MONGO_BIN` | Loads 1, 100, 1,000 or 10,000 active monitors in the release server. Pauses the disposable database, observes an in-flight commit and samples process RSS for three seconds before restoring storage and verifying publication. [MongoDB worker samples](measurements/worker-memory-mongodb.jsonl) |
| `paging.py --binary BIN --storage ADAPTER` | Seeds a million canonical rows, starts an actual worker and traverses all 5,000 pages at the original watermark while a new finalized block is published. |
| `outage.py --binary BIN --storage ADAPTER` | Enqueues 10 batches/s for a 30-minute receiver outage. The receiver recovers at up to 50 acknowledgements/s, loses the first success response and checks stable IDs, sequence and exactly one effect per ID. |
| `delivery_crash.py --binary BIN --storage ADAPTER` | Stops the publisher after a SQLite receiver commits the first effect, waits for the receiver to send HTTP 204, then kills and restarts the publisher. Both databases retried sequence 1 with the same payload and then acknowledged 2, 3 and 4. Each receiver retained exactly four effects. [PostgreSQL](measurements/delivery-crash-postgres.json) · [MongoDB](measurements/delivery-crash-mongodb.json) |
| `retention.py --binary BIN --storage ADAPTER` | Sets a 1,000-byte limit per subscription. An overflowing subscription stalls while another completes 12 heights. Verifies that a revision switch rolls back when its notification would exceed the cap, then redrives the queue and publishes the switch in order. The oversized eight-transfer block publishes zero rows or coverage. |

With 10,000 active MongoDB monitors covering 100,000 heights each, the release server's peak resident memory during the storage stall was 59.46 MiB for overlapping ranges and 58.63 MiB for disjoint ranges. One storage write was in flight. RSS stayed flat in the overlapping sample and grew by 92 KiB in the disjoint sample. These measurements include the HTTP server, both worker lanes, loaded definitions and runtime allocations. Each run seeded its active registry from an API-created monitor before enabling the chain.

The receiver outage fixture publishes ten heights per second and imposes a 20 ms minimum interval between acknowledgements. Its drain clock starts when the receiver becomes available, including retry backoff. It records when the receiver catches up to within two heights of still-moving finality. The current fixture then stops input, requires the storage-backed pending count to reach zero and checks exactly one consumer effect per published ID. Both short release-build runs reached zero. [PostgreSQL short run](measurements/outage-short-postgres.json) · [MongoDB short run](measurements/outage-short-mongodb.json)

Both release builds passed the 30-minute receiver outage. Each continued to index ten heights per second while its receiver returned HTTP 503. Each retried the first accepted payload with the same ID after its HTTP response was lost. All subsequent sequences arrived in order. The receiver recorded one effect per ID, and each database reported zero pending deliveries after input stopped.

| Release build | Published height at recovery | Catch-up with input still running | Upper bound through durable acknowledgement | Unique consumer effects | Repeated attempts |
| --- | ---: | ---: | ---: | ---: | ---: |
| [PostgreSQL](measurements/outage-postgres.json) | 17,999 | 541.839 s | 544.962 s | 23,418 | 1 |
| [MongoDB](measurements/outage-mongodb.json) | 17,999 | 547.017 s | 551.435 s | 23,470 | 1 |

The upper bounds subtract the 1,800-second outage from the wall time between server process launch and the completed measurement file. They include startup, the durable zero-pending check and database cleanup. Both bounds are below the 600-second recovery budget. The time series include minute samples from the monitor and delivery APIs and more frequent samples near each deadline. Monitor and delivery snapshots are separate HTTP requests. Each record identifies its executable by SHA-256. [PostgreSQL observations](measurements/outage-observations-postgres.jsonl) · [MongoDB observations](measurements/outage-observations-mongodb.jsonl)

In the first development runs, PostgreSQL caught the moving head in 570.88 s. MongoDB exceeded the 600 s deadline with 252 of 23,980 published jobs pending at its last sample. A second pair reached zero on both databases, catching up in 545.38 s on PostgreSQL and 559.02 s on MongoDB. These shared-host observations identify the executable for each run. [Earlier PostgreSQL runs](measurements/outage-development-postgres.jsonl) · [Earlier MongoDB runs](measurements/outage-development-mongodb.jsonl)

With one permanently unavailable historical range, the release builds published 25 observed live updates at p95 117.75 ms on PostgreSQL and 125.40 ms on MongoDB against a two-poll budget of 200 ms. Both completed the historical range after the source recovered. [PostgreSQL live lag](measurements/mixed-release-postgres.json) · [MongoDB live lag](measurements/mixed-release-mongodb.json)

The post-v0.9 two-process failover took 120.145 s on PostgreSQL and 120.209 s on MongoDB with the 120-second storage lease. Both replays covered heights 1–40 and retained all 40 event rows and 40 successful call rows. The canonical call digests matched. The composite ABI fixture also produced identical decoded values and filter rejection digests on both stores. A replay with a different rejected log position failed comparison even though the result and decoder exception digests matched. [PostgreSQL failover](measurements/failover-roadmap-postgres.json) · [MongoDB failover](measurements/failover-roadmap-mongodb.json) · [ABI parity](measurements/abi-postgres.json)

The full million-row snapshots had the same digest, `dcdde69de834a8eabf9ff4e75498afaa9e775c8bfa3fd1d45dd66b547923bb6a`. Deep 200-row HTTP pages had p95 latencies of 26.94 ms on PostgreSQL and 5.14 ms on MongoDB in concurrent release-build runs. Seeding bypasses historical ingestion so the timing measures the query API. [PostgreSQL pages](measurements/paging-postgres.json) · [MongoDB pages](measurements/paging-mongodb.json)

With 25 matches per height across 1,000 heights, both adapters returned and delivered all 25,000 ordered occurrences. They produced the same digest, including repeated identical transfers in one transaction at different log positions. In a separate 10,000-height zero-match replay, both advanced through the final hash with zero results or webhook payloads. [Dense PostgreSQL](measurements/dense-postgres.json) · [Dense MongoDB](measurements/dense-mongodb.json) · [Empty PostgreSQL](measurements/empty-postgres.json) · [Empty MongoDB](measurements/empty-mongodb.json)

The dense call replay used 32,768 transactions over 512 finalized heights. The full-block and receipt oracle classified 2,048 contract creations, 7,648 calls to another address or selector, 3,840 reverted candidates and 19,232 successful transfers. Both storage adapters matched every successful call’s original transaction index, sender, 256-bit amount and recipient. Each published 512 contiguous commit spans with the same result digest. PostgreSQL published in 6.77 s and MongoDB in 8.67 s. The release runs used the storage-only build, default receipt settings and 100 ms polling on the shared host. Every sixteenth block had only one eligible transaction. PostgreSQL used 208 whole-block receipt requests, 816 targeted batches and 32 singles. MongoDB used 465 whole-block requests, 45 targeted batches and 32 singles. Each adapter learned costs independently during its run. Raw records include physical requests, JSON-RPC elements, traffic, indexer and database CPU, peak RSS and storage growth. [PostgreSQL calls](measurements/dense-calls-postgres.json) · [MongoDB calls](measurements/dense-calls-mongodb.json)

An upgrade from the v0.8.0 release tag (`51ec488`) on both stores preserved 16 call rows and 16 event rows with previously unrecorded identity fields shown as null. Replaying into shadows recovered block hashes, transaction indices and senders or emitters. Both stores matched the independently computed comparison digests, rejected a divergent shadow with the same row count, and preserved the original export. [Upgrade procedure](upgrade.py) · [PostgreSQL upgrade](measurements/upgrade-postgres.json) · [MongoDB upgrade](measurements/upgrade-mongodb.json)

## Public historical data

```sh
python3 -B benchmarks/replay/archive_trial.py ethereum-mainnet
python3 -B benchmarks/replay/archive_trial.py base-mainnet
cargo test -p parseon-rpc archive_matches_two_pinned_receipt_digests -- --ignored
cargo build --locked --release -p parseon-server --no-default-features --features postgres-storage
python3 -B benchmarks/replay/archive_server.py --binary target/release/parseon
```

The Python trial compares every matching USDC log with all receipts of each pinned full block. It verifies transaction positions, topics, data, log indices and consecutive parent hashes. The Rust test exercises the SQD adapter itself against the independent pinned digests. Both use the SQD finalized stream. The RPC trials used PublicNode URLs from ChainList. Set `TRIAL_RPC_URL` to use another endpoint with full receipt history. Supply both `--start` and `--end` to sample another interval. [ChainList RPC registry](https://github.com/DefiLlama/chainlist/blob/main/constants/extraRpcs.js) · [SQD EVM API](https://docs.sqd.dev/en/portal/evm/api)

| Chain / archive dataset | Earliest and last verified heights | Transfers | RPC bytes | Archive bytes | Observed finalized head difference |
| --- | --- | ---: | ---: | ---: | ---: |
| Ethereum / `ethereum-mainnet` | 26,595,759–26,595,760 | 142 | 3,694,912 | 67,854 | 0 heights |
| Base / `base-mainnet` | 68,333,898–68,333,899 | 8 | 110,971 | 4,175 | 0 heights |

Each observation sampled the RPC and archive heads several seconds apart. Each archive response covered the requested two heights in one page. RPC totals include chain identity, finalized head and all receipts plus full blocks. These anonymous requests used no paid account and exposed no billed credit count. Historical availability and public quotas depend on the endpoint. The tested adapter supplies finalized event logs. JSON-RPC supplies successful top-level call receipts and authoritative block anchors. The synthetic chain used for the competitor comparison has no hosted HyperSync dataset. A real-chain comparison of Envio acquisition requires a token. [Ethereum observations](measurements/archive-ethereum.json) · [Base observations](measurements/archive-base.json) · [HyperSync access](https://docs.envio.dev/docs/HyperSync/api-tokens)

The server trial starts a fresh PostgreSQL database for each mode, registers the public RPC endpoint through HTTP, creates a bounded USDC monitor and follows every signed result page. It compares all decoded fields and covering hashes with a separate full-receipt traversal. To retain all observed API rows, add `--raw-output-dir DIRECTORY`. The archive gate requires a successful SQD page and zero fallback warnings. A fallback still produces a row-parity observation and exits with a failed source gate. Each two-height sample fits inside the default four-height overlap, so the registered RPC verifies both heights. Server timings on these samples measure end-to-end parity and availability; larger ranges are needed to measure acquisition savings. [Server trial](archive_server.py)

| Chain | Registered RPC | Direct RPC rows | SQD with RPC overlap rows | HTTP digest prefix |
| --- | --- | ---: | ---: | --- |
| Ethereum | PublicNode | 142 | 142 | `d5aa89763dc28189` |
| Base | Tenderly public gateway | 8 | 8 | `0113ffa9df381416` |

Both SQD runs recorded a successful archive page and zero fallbacks. Each RPC-only run returned the same ordered rows and covered the same finalized hashes as its SQD counterpart. The per-run records include the executable hash and the compressed JSON Lines filename for all observed API rows. [Ethereum measurements](measurements/archive-server-ethereum.jsonl) · [Base measurements](measurements/archive-server-base.jsonl)

Base PublicNode served the reference blocks and receipts but required a personal token for its genesis header. Base's official endpoint registered successfully, then failed to publish the historical range within 180 seconds. Tenderly’s public Base RPC, listed by ChainList, supplied the genesis, finalized and historical data needed for registration and replay. During the trials the public SQD Portal also returned HTTP 529 with a ten-second retry delay. A Base fallback run published all eight rows with the same digest and terminal hash before the archive recovered. [PublicNode response](measurements/archive-server-base-publicnode.json) · [Official Base endpoint observation](measurements/archive-server-base-official.json) · [Fallback observation](measurements/archive-server-base-fallback.jsonl) · [Base network details](https://docs.base.org/get-started/connect-to-base)

An eight-height run on each chain exercised an archive page with a four-height RPC overlap and four additional archive heights. The final executable returned all 568 Ethereum transfers at heights 26,595,759–26,595,766 and all 23 Base transfers at heights 68,333,898–68,333,905. Direct RPC, the confirmed SQD page on each chain and the independent full-receipt traversal agreed on rows and boundaries. The Ethereum run also recorded an archive failure followed by a successful complete RPC fallback. Reproduce the extended run by passing `--reference measurements/archive-ethereum-eight.json` or `--reference measurements/archive-base-eight.json` from the replay directory to `archive_server.py` with the corresponding `--dataset`. [Ethereum receipt oracle](measurements/archive-ethereum-eight.json) · [Ethereum server runs](measurements/archive-server-ethereum-eight.jsonl) · [Base receipt oracle](measurements/archive-base-eight.json) · [Base server runs](measurements/archive-server-base-eight.jsonl)

## PostgreSQL layout experiment

Use `python3 -B benchmarks/replay/layout.py` and repeat with `--disjoint`. Each runs isolated databases at 100, 1,000 and 10,000 monitors with ten associations per monitor. The shared prototype partitions occurrences by height, records memberships and queries them with a join. The per-monitor layout creates native typed tables. Raw output contains actual query plans with buffers, create/drop latency distributions, sampled relation locks, WAL, catalog relation counts and total database growth per association.

At 10,000 overlapping monitors the per-monitor fixture created 30,003 relations and generated 262.5 MB of WAL. The shared prototype used 71 relations and 20.0 MB of WAL. Create p95 was 49.37 ms versus 0.16 ms, and growth was 6,110 versus 120 bytes per membership. This ten-row workload magnifies catalog costs. Shared deletion removes memberships and retains raw occurrences, so its drop timing excludes garbage collection. Production keeps native typed tables. A migration would also need typed per-revision views, compatibility for existing SQL consumers and measured costs at production row densities. [Overlapping sample and plans](measurements/layout-overlap.jsonl) · [Disjoint sample and plans](measurements/layout-disjoint.jsonl)

## Cost and operator trials

`economics.py` scales a resource-enabled sparse replay to a million finalized heights or acknowledged matches. It reports indexer and database CPU hours, requests, network transfer, retained database growth and PostgreSQL WAL separately. Supply an optional JSON rate card with prices per resource and a retention horizon, for example `--rates rates.json --retention-days 30`. A rate card may contain per-method RPC prices under `rpc_method_prices`. The priced subtotal covers only the supplied components. Public endpoints supplied no invoice, and local hardware has no billed CPU rate. Absolute production cost depends on the supplier, data density and retention. One additional 100,000-height reference run timed out at 650 seconds while the 10,000-table DDL experiment was active. Its partial timing is excluded.

In the cost sample the PostgreSQL indexer used 0.23 CPU seconds and its database used 0.287 CPU seconds for 100,000 sparse heights. Scaling those counts gives 2.30 and 2.87 CPU seconds per million heights. The same extrapolation gives 5,590 RPC requests and 7.39 MB of response bodies. This short run included 100 matches, one rejected delivery and a restore/redrive after timing. Database growth includes allocation granularity and storage-engine checkpoint timing. Use the measurements as inputs for this fixture and measure the actual retention workload separately. [PostgreSQL resources](measurements/resources-postgres.json) · [MongoDB resources](measurements/resources-mongodb.json)

Start the [local operator trial](OPERATOR_TRIAL.md) with three independent teams and record the sample size. It includes a running live monitor, two manifests, receiver failure and recovery, a receiver-effect check and an incumbent fixture mode. Each team starts from the same ABI and a running live monitor, adds a historical monitor, changes its definition in shadow, queries a pinned result page, then recovers a rejected delivery on Parseon and its incumbent. Record hands-on minutes separately from background catch-up, custom code, lost or duplicate effects, live interruptions and billed resource use. A proposed pilot win requires at least two of three teams to halve hands-on time with equivalent completeness. This repository contains engineering measurements. Independent pilot responses and a multi-day workload soak are outstanding.

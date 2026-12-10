# Event-to-PostgreSQL comparison

The fixture scans heights 1 through 5,000 on replay chain 31337. The contract emits one matching ERC-20 transfer every 100 heights, including the final height. A second log in each transaction has a different emitter. Latest is 5,030 while the finalized boundary is 5,000. Ponder 0.16.10 uses a 30-block confirmation distance on this chain. The same ordered 50-row digest can be verified from the full transaction receipts by calling `Corpus.expected_rows()`.

Each repeat starts a fresh PostgreSQL 16 container with `fsync` and `synchronous_commit` enabled, a replay RPC server and an empty indexer working directory. Timing begins immediately before process launch and ends when an independent PostgreSQL connection sees all 50 rows and maximum result height 5,000. Durations include the indexer's migrations, startup and subscriptions. Database startup and dependency installation run before timing. The observer polls at 10 ms plus SQL client overhead. All fixtures run on loopback with the same deterministic responses and no injected latency or provider credits. RPC byte counts are JSON bodies and omit transport framing.

The normalized SHA-256 digest covers event kind, block number, transaction hash, log index, sender, recipient and decimal value in descending onchain order. All three implementations retain rows in PostgreSQL. Package installation, generated TypeScript startup, polling behavior and requests to enrich events differ across indexers. These process-start measurements describe this finite local workload. Hosted archive paths, long-running throughput, operator time and billed costs need separate measurements.

## Run

Use Python 3, PostgreSQL's `psql` client, Docker and Node.js. Install the pinned Ponder dependency tree and the Linux x86-64 rindexer v1.2.1 release into a temporary directory. The harness copies each project to a fresh directory per run. It alternates default and tuned runs.

```sh
work=$(mktemp -d)
cp -R benchmarks/replay/competitors/ponder "$work/ponder"
npm --prefix "$work/ponder" ci --ignore-scripts --no-audit --fund=false
curl --fail --location --output "$work/rindexer.tgz" \
  https://github.com/joshstevens19/rindexer/releases/download/v1.2.1/rindexer_linux-amd64.tar.gz
echo "c157afd36b9e005df92d77421c3f3eb332f7be705d0d6aea05d919fad5ee3f9c  $work/rindexer.tgz" | sha256sum --check
tar -xzf "$work/rindexer.tgz" -C "$work"
cargo build --locked --release -p parseon-server --no-default-features --features postgres-storage
python3 -B benchmarks/replay/competitors.py --indexer parseon --executable target/release/parseon
python3 -B benchmarks/replay/competitors.py --indexer rindexer --executable "$work/rindexer_cli"
python3 -B benchmarks/replay/competitors.py --indexer ponder \
  --executable "$work/ponder/node_modules/.bin/ponder" --ponder-node-modules "$work/ponder/node_modules"
```

The Parseon fixture uses the PostgreSQL-only release build. It waits for readiness, creates a chain, and creates its monitor through HTTP after process launch. Its tuned profile sets `DEFAULT_BATCH_SIZE=1000` and `POLL_INTERVAL_MS=100`. The first measured binary SHA-256 was `01d87b3d2c453ab5ff7a434647549a7f62c7daeac1e7193307cfb4be34a2fbd7`.

The rindexer fixture uses the declarative PostgreSQL event table. Its tuned profile sets `max_block_range` to 1,000 and `block_poll_frequency` to `rapid`. The Ponder fixture uses one onchain table and one insert per transfer. Its tuned profile sets `ethGetLogsBlockRange` to 1,000 and `pollingInterval` to 100 ms. These fixed-window experiments have no claim to being optimal tuning for these indexers. [rindexer v1.2.1](https://github.com/joshstevens19/rindexer/releases/tag/v1.2.1) · [Ponder on npm](https://www.npmjs.com/package/ponder/v/0.16.10)

## Measurements

The host ran Linux x86-64 on a Ryzen 7 5700G with 8 physical cores, 16 threads and 27.3 GiB usable RAM. PostgreSQL image digest was `sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a`. Node.js was v24.22.0 and Python was 3.14.10. The comparison used one indexer at a time in each trial. The host also served development builds and other local verification, so these measurements include shared-host variance.

### Verification trials on 2026-12-10 UTC

The same PostgreSQL release executable used for the four-configuration verification ran against the pinned competitor versions. Two separate 10-batch/s webhook outage fixtures ran in the background on this shared host. All 30 repeats returned the expected 50-row digest.

| Indexer | Configuration | Repeats | Median (s) | Range (s) |
| --- | --- | ---: | ---: | ---: |
| Parseon release build | default | 5 | 4.8468 | 4.8204–4.8619 |
| Parseon release build | tuned | 5 | 1.0335 | 0.9713–1.1834 |
| rindexer 1.2.1 | default | 5 | 0.2568 | 0.2385–0.2601 |
| rindexer 1.2.1 | tuned | 5 | 0.2585 | 0.2563–0.2610 |
| Ponder 0.16.10 | default | 5 | 6.6621 | 5.7845–6.7446 |
| Ponder 0.16.10 | tuned | 5 | 6.6132 | 6.4612–6.7509 |

The ordered SQL digest was `26ca110c9b5c3c8292c83a5094b50a4b6e445306ac65551153198fc7b0d0cda1`. The per-run JSON includes UTC start time, the SHA-256 of the process executable, the finalized hash, RPC method counts and body bytes. Ponder used the committed dependency lockfile, SHA-256 `e6a313997df7f0323d2a1a925abeba9100890dce362e96746bad30664fb5749d`. [Parseon runs](../measurements/competitor-parseon-20261210.jsonl) · [rindexer runs](../measurements/competitor-rindexer-20261210.jsonl) · [Ponder runs](../measurements/competitor-ponder-20261210.jsonl)

### Reference trials on 2026-12-09 UTC

| Indexer | Configuration | Repeats | Median (s) | Range (s) | Digest |
| --- | --- | ---: | ---: | ---: | --- |
| Parseon second development build | default | 5 | 5.1866 | 5.0183–5.3456 | `26ca110c9b5c…` |
| Parseon second development build | tuned | 5 | 1.2755 | 1.1904–1.7799 | `26ca110c9b5c…` |
| Parseon initial development build | default | 5 | 6.2359 | 5.5817–7.5681 | `26ca110c9b5c…` |
| Parseon initial development build | tuned | 5 | 1.9221 | 1.4962–3.6478 | `26ca110c9b5c…` |
| rindexer 1.2.1 | default | 5 | 0.3736 | 0.3322–0.3944 | `26ca110c9b5c…` |
| rindexer 1.2.1 | tuned | 5 | 0.3854 | 0.3546–0.4475 | `26ca110c9b5c…` |
| ponder 0.16.10 | default | 5 | 7.4404 | 6.6543–7.5362 | `26ca110c9b5c…` |
| ponder 0.16.10 | tuned | 5 | 7.1285 | 6.7345–7.3836 | `26ca110c9b5c…` |

The second development trial used binary SHA-256 `f9cd2e4357954a017099a46003e40179ccbf074f34f128b40561a24525cea1be`, including the scheduler retries and transaction limits. The two Parseon snapshots were measured at different times on the shared development host. Differences between those medians include host-load variation.

Full timings, hashes and RPC counters are in the [second Parseon runs](../measurements/parseon-final.jsonl), [initial Parseon runs](../measurements/parseon.jsonl), [rindexer runs](../measurements/rindexer.jsonl) and [Ponder runs](../measurements/ponder.jsonl).

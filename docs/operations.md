# Operating Parseon

The default listener is `127.0.0.1:8080`. The development Compose profiles also bind their database, pgAdmin and eRPC ports to loopback. An uncredentialed loopback listener grants local callers administrative access. Use credentials for shared machines, reverse proxies and published container ports.

## Authenticated deployment

Set the following environment before launching the server. Keep each generated credential in a secret store and share it only with its intended clients. Put a TLS reverse proxy in front of Parseon when requests traverse a network. Bind the backing port to an interface reachable only by the proxy.

```sh
export ADMIN_TOKEN="$(openssl rand -hex 32)"
export OPERATOR_TOKEN="$(openssl rand -hex 32)"
export READER_TOKEN="$(openssl rand -hex 32)"
export HTTP_LISTEN=0.0.0.0:8080
export RPC_ALLOWED_ORIGINS=https://rpc.example.org,http://erpc:4000
export CORS_ORIGINS=https://console.example.org
export MAX_OPERATOR_BACKFILL=100000
```

A network listener requires `ADMIN_TOKEN` and at least one allowed RPC origin. Reader and operator tokens are optional. Supply a distinct credential of at least 32 visible ASCII characters for each enabled role. Clients send `Authorization: Bearer <token>`. The embedded Swagger UI supports bearer credentials.

| Role | Access |
| --- | --- |
| Reader | Read chains, monitors, status, metrics and results. Preview filters. |
| Operator | Reader access plus create and pause or resume monitors. Each new monitor can cover at most `MAX_OPERATOR_BACKFILL` already-finalized heights at registration. |
| Admin | All operations, including registry updates, destructive operations and larger backfills. |

`RPC_ALLOWED_ORIGINS` compares the exact scheme, hostname and effective port of each endpoint, including during startup. The RPC client declines redirects. Include the origin of a trusted private eRPC gateway to use its chain-specific paths. Control network egress and DNS for the named hosts. `CORS_ORIGINS` grants browser access to the listed origins. Its default is empty.

`GET /healthz` checks process liveness. `GET /readyz` pings the selected storage backend and returns HTTP 503 after a failed check or a two-second timeout. Both are public. After storage initialization, the management listener accepts requests while registered chains undergo their startup probes. Up to eight probes run concurrently with a ten-second deadline each. Transient failures retry automatically with jittered exponential backoff. Read `GET /chains/{chain_id}/health` for one chain or `GET /status` for all chains. Each worker reports its finalized source head, the greatest number of requested heights remaining on an active monitor, its latest successful commit time and age, and the first blocked interval per scheduling lane. A commit timestamp first appears after this worker publishes durable progress. An idle worker can report zero lag while its last commit ages. Webhook deployments expose the oldest pending delivery through `GET /deliveries`.

Admins can inspect `GET /chains/{chain_id}/deletion-impact` or `GET /monitors/{id}/deletion-impact` before deleting. Each response counts the affected physical monitors and their stored result rows in one database snapshot, including shadow revisions when inspecting a chain or their logical monitor. Counts describe the time of the request. Indexing and new registrations may change them before deletion.

Mutations produce audit log entries with route, method, numeric resource ID when present, credential scope and response status. Tokens, request bodies and query strings are excluded. API errors include a machine-readable `code` and a human-readable `error` message. SIGTERM and Ctrl-C start a graceful drain with a 30-second deadline.

### Container deployment

The [production Compose file](../deploy/compose.yml) runs Parseon as a non-root service with a read-only root filesystem, a readiness check and a loopback port for a reverse proxy. Provision a backed-up database reachable from the container. MongoDB requires a replica set. Store this environment in a private file and substitute the values for your deployment.

```dotenv
PARSEON_IMAGE=ghcr.io/melonges/parseon:<version>-postgres
STORAGE_URL=postgresql://parseon:<password>@db.example.org/parseon?sslmode=verify-full
ADMIN_TOKEN=<generated-token>
RPC_ALLOWED_ORIGINS=https://rpc.example.org
```

```sh
docker compose --env-file production.env -f deploy/compose.yml up -d --wait
curl -fsS http://127.0.0.1:8080/readyz
```

Use the `mongodb` image variant for MongoDB and set `STORAGE_DATABASE` to the intended database if it differs from `parseon`. The `postgres-webhook` and `mongodb-webhook` variants also require `WEBHOOK_URL` and `WEBHOOK_SECRET`. The [image workflow](../.github/workflows/images.yml) builds these four variants on explicit dispatch from a version tag. For a local image, use the same Dockerfile and set `PARSEON_IMAGE` to the local tag.

### Alerts and finalized conflicts

Load the [Prometheus alert rules](../deploy/prometheus.rules.yml) and scrape `/metrics` with the reader bearer token. The defaults alert on a blocked indexing lane after five minutes, a suspended chain and a webhook queue with work older than five minutes. For a blocked lane, correlate the reported interval and age with the RPC endpoint's history and receipt availability. For an aging queue, inspect `/deliveries` and redrive the blocked head after correcting the receiver.

A finalized hash conflict suspends the affected chain. Read `GET /chains/{chain_id}` and record `last_conflict.number`, `expected` and `observed` before making a change. Compare both hashes with an independently trusted endpoint at that height. If the endpoint disagrees with Parseon's persisted checkpoint, keep the chain suspended while you inspect its recorded coverage and choose a trusted recovery point. If a replacement endpoint agrees with the recorded checkpoint, patch the chain's `rpc_url` and set `enabled: true`. Wait for its health state and cursor to recover, then compare the coverage and result digest across the recovery boundary. The conflict record remains available after resumption.

## Monitor manifests

A version 1 JSON manifest names one immutable monitor. First register its chain. Save the example as `transfers.json` and set a start height the endpoint can serve.

```json
{
  "version": 1,
  "name": "usdc-transfers-v1",
  "monitor": {
    "chain_id": 1,
    "address": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
    "signature": "event Transfer(address indexed from,address indexed to,uint256 amount)",
    "start_block": 21000000,
    "end_block": 21001000
  }
}
```

```sh
parseon plan transfers.json
parseon apply transfers.json
```

The `signature` field accepts a human-readable declaration, a JSON ABI fragment, or a full ABI with an explicit overload selector. For example, set it to `{"abi": [ ... ], "item": "function transfer(address,uint256)"}` using the contract ABI array. Include the kind (`function` or `event`) and canonical parameter types. Parseon retains the selected fragment and its content hash.

Both commands use the running API. Set `PARSEON_API_URL` and `PARSEON_API_TOKEN` to target a shared deployment. Readers can use `POST /manifests/plan`. Operators can also use `POST /manifests/apply`. Both accept the same manifest body. A plan returns the current finalized height, estimated remaining heights, source, selector or topic, and any existing named monitor. It performs no writes. Applying a new name creates one monitor. Reapplying the same file returns that monitor and preserves its enabled state and cursor. A conflicting definition under the same name returns HTTP 409. Use a new name to index a changed definition independently. To keep the existing monitor and delivery subscription, stage the replacement as a revision. Names are global and accept 1–128 ASCII letters, digits, dots, underscores or hyphens.

Omitting `start_block` starts the monitor at the finalized head observed during apply. The plan estimate reflects the head observed during plan. The exact ABI string and its Keccak-256 hash are stored at creation. Reformatting a signature changes that definition. Monitors created before this metadata was recorded report null for both fields.

## Rebuilding stored results

`parseon rebuild MONITOR_ID` starts a shadow monitor at the original start height with the original target, filter and decode policy. The original must have a cursor and be paused or completed. The shadow stops at that cursor. Repeating the command for the same source generation and height returns the same shadow. Shadow rows generate no webhook deliveries.

Use `GET /monitors/{shadow_id}` to follow the cursor. If a source cannot serve the requested history, the shadow stays at its last verified boundary. When it completes, `parseon rebuild MONITOR_ID --revision SHADOW_ID` compares identities, counts, decoded values, available historical provenance and decoder exceptions. The report includes SHA-256 digests of the comparable rows. A pre-upgrade row may lack its original block hash, transaction index or sender. Those fields are compared whenever present in the original. The shadow obtains them from pinned history.

`parseon rebuild MONITOR_ID --revision SHADOW_ID --publish` verifies the prefix again and atomically switches publication to the matching revision. The transaction checks the source cursor, hash, generation and active revision. Paused monitors stay paused through the switch. Resume with `PATCH /monitors/{id}` and `{"enabled":true}` using the original monitor ID. The worker continues from the next height with the original end bound, including an open-ended range. New deliveries use the same subscription and sequence as before the switch. Completed monitors stay completed.

To change a named monitor's target, ABI, filter, activation positions or decode policy, retain its manifest name, chain and block range. Pause it and run `parseon rebuild MONITOR_ID --manifest changed.json`. This creates an independent, bounded physical revision. Repeat the command to reuse the same shadow. Inspect its result and exception pages and run `parseon rebuild MONITOR_ID --revision SHADOW_ID` for the two counts, digests and `comparison_id`. If the outputs differ as intended, publish with `--publish --accept-comparison COMPARISON_ID`. Parseon checks the comparison again and verifies the finalized boundary in the publication transaction. Resume the logical monitor with its original ID. Ordinary rebuilds always require matching output. A legacy monitor must first establish a verified hash through an ordinary rebuild. The HTTP equivalents are `POST /monitors/{id}/revisions` with the revised manifest and `POST /monitors/{id}/revisions/{shadow_id}/publish?accept_comparison=COMPARISON_ID`.

Result pages include the physical `revision_id`. Existing pagination tokens return `stale_cursor` on a revision change. Read a frozen export at `GET /monitors/{id}/revisions/{revision_id}/results`. The initial physical revision uses the original monitor ID. PostgreSQL tables retain their physical IDs. Deleting the logical monitor removes its staged and published revisions, and the deletion preview includes their rows.

The same operations are available through `POST /monitors/{id}/rebuild`, `POST /monitors/{id}/revisions/{shadow_id}/compare` and `POST /monitors/{id}/revisions/{shadow_id}/publish` with admin credentials.

The upgrade drill runs v0.8.0 and the current binary against one disposable database. It records the v0.8 exports, establishes a trusted anchor, verifies both call and event shadows against independent hashes, rejects a differing replay and checks recovery from a finalized conflict. Supply binaries built for the same storage adapter.

```sh
python3 -B benchmarks/replay/upgrade.py --storage postgres --old-binary /path/to/v0.8.0-postgres --binary /path/to/current-postgres
python3 -B benchmarks/replay/upgrade.py --storage mongodb --old-binary /path/to/v0.8.0-mongodb --binary /path/to/current-mongodb
```

The [address activity upgrade drill](../benchmarks/replay/upgrade_activity.py) covers populated v0.9.0 databases on both backends. It restores a backup containing the active revision, coverage, pending deliveries and sequence state alongside the receiver's SQLite deduplication records. It verifies cursor hashes, result digests and exact redelivery before checking the receiver's final effects. Supply webhook-enabled builds of v0.9.0 and the version under test.

```sh
python3 -B benchmarks/replay/upgrade_activity.py --storage postgres --old-binary /path/to/v0.9.0-postgres-webhook --binary /path/to/current-postgres-webhook
```

## Running a standby

Start two instances of the same build with the same storage, RPC origin policy, credentials, webhook signing secret and destination. Use separate listener addresses. With the local environment already configured, run one command in each shell.

```sh
HTTP_LISTEN=127.0.0.1:8080 parseon
HTTP_LISTEN=127.0.0.1:8081 parseon
```

Both instances serve the management API. The database grants one 120-second writer lease per chain. A new owner checks the most recent published boundary before resuming the contiguous stream. Stopping a healthy instance releases its lease. A stopped or disconnected process can hold it until expiry. Webhook dispatchers share independently leased jobs and can run on both instances. Keep management probes and backups independent of worker ownership. The failure drill freezes the publisher mid-fetch, leaves it stopped through lease expiry, resumes it during standby indexing, and compares the resulting ranges and identities. [Failover drill](../benchmarks/replay/failover.py)

To exercise a restore, run the replay harness with `--webhook --test-redrive --restore` against a webhook-enabled build. It stops the server, dumps the isolated database, restores into a fresh database and verifies the same monitor, signed result page, coverage and dead letter before redrive. For a live deployment, capture a consistent database backup containing the entire schema, including the pagination key, chain registry, leases, results and delivery counters. Keep receiver deduplication records across restores. Restoring an older publisher snapshot can cause previously acknowledged deliveries to be sent again.

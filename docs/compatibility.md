# Compatibility

After 1.0, releases within a major version preserve the documented HTTP routes and field meanings, manifest versions, pagination behavior, webhook operations, and PostgreSQL result columns described here. A release can add response fields and routes. Clients should read the fields they use and allow extra fields. Breaking changes require a major version after 1.0. Before 1.0, breaking changes use a minor version, and compatible changes can ship in a patch. Review the [changelog](../CHANGELOG.md) for each upgrade.

## HTTP API and manifests

The running server publishes its HTTP contract at `/api-docs/openapi.json` and serves Swagger UI at `/swagger-ui/`. Use the OpenAPI definition from the release you deploy. Availability of delivery administration depends on the webhook build. Chain RPC URLs are write-only. Use the documented management roles for API access. [Deployment guide](operations.md)

The ID returned when creating a monitor is its logical ID. Use it for progress, enablement and the active results. Publishing a rebuilt revision updates the physical ID used for active results and keeps the logical ID. A results page exposes both `monitor_id` and `revision_id`. Read a chosen physical revision at `GET /monitors/{id}/revisions/{revision}/results`. Deleting the logical monitor removes its revision history.

Manifests select their format with `version: 1`. Reapplying the same named definition preserves its monitor ID and progress. To change a named definition in place, stage a revision with the same name, chain and block range, compare its output, and publish it. A changed definition can remove prior results or add historical matches. [Manifest and revision procedures](operations.md)

## Pagination

Result pages order rows by descending block and occurrence position. The first page pins a watermark containing the height, hash and generation. Pass the opaque `next_cursor` on the same route with the same bounds and filters. Keep the pagination signing key in database backups and use one storage database for replicas. This lets a valid cursor survive a process restart.

A regular cursor can become stale when a monitor changes generation or its active revision switches. On HTTP 409, start a new page sequence or select a specific physical revision. A published physical revision supports `publication=true` to export its immutable prefix through the switch boundary. Continue with the same mode and cursor, even when the revision has indexed beyond that boundary or been superseded. Preserve the revision and its storage when an external receiver still needs to finish exporting it. [Result API](adapters.md#reading-finalized-results)

## Webhook interface

Version 2 guarantees at-least-once delivery in subscription sequence order. A subscription belongs to a destination URL, chain and logical monitor. Verify the timestamp and signature against the exact HTTP body, deduplicate on `delivery_id`, and acknowledge only after durably committing the receiver's effects. Keep deduplication state with the receiver's backup.

- `apply` delivers finalized results. Its optional `revision_id` identifies the physical revision for newly queued jobs. Previously queued jobs can omit it.
- `revision_changed` records the previous and new physical revision IDs and the finalized height and hash at the switch. Replicas of monitor results can export the new revision through that boundary, replace their existing history, then apply later deliveries. A receiver that consumes notifications alone can record the switch and acknowledge it.

The signing and retry rules apply to both operations. [Webhook delivery contract](adapters.md#webhook-delivery)

## PostgreSQL result tables

The supported direct SQL interface is read-only `SELECT` access to `monitor_<revision_id>_results` for an existing physical revision. Resolve the physical revision through the API. Use the committed watermark for export bounds and add an explicit order when row order matters. MongoDB deployments expose consumer reads through the HTTP API.

| Columns | Representation |
| --- | --- |
| `block_number`, `tx_hash` | Block height as `BIGINT` and transaction hash as 32-byte `BYTEA`. Calls and address activity use transaction hash as row identity. Events use transaction hash and `log_index`. |
| `block_hash`, `transaction_index`, `generation` | Finalized hash as `BYTEA` and transaction position and generation as `BIGINT`. Older migrated rows can have null provenance and use `-1` for an unknown transaction index. |
| `log_index`, `source_address` | The log index as `BIGINT` on event results. The source address as `BYTEA` is the event emitter or call sender and can be null on older rows. |
| `p0`, `p1`, … | Call inputs or event parameters in ABI order. Solidity integers use `NUMERIC`, booleans use `BOOLEAN`, strings use `TEXT`, addresses and bytes use `BYTEA`, and composites use `JSONB`. Indexed dynamic strings and bytes expose their topic hash as `BYTEA`. Use the revision definition to map the columns to parameter names. |
| `activity` | Address activity details as `JSONB`, including roles and logs. A new row has a block timestamp in seconds since the Unix epoch. |

For example, read the identity columns for physical revision 42 through height 1000 with a read-only database role.

```sql
SELECT block_number, encode(tx_hash, 'hex') AS transaction_hash
FROM monitor_42_results
WHERE block_number <= 1000
ORDER BY block_number DESC, tx_hash DESC;
```

Embedded migrations run at startup. They can add columns, backfill representations, or rebuild indexes. Include all schema objects and migration history in backups, and validate upgrades against a restored copy before changing a live database. Grant reporting roles access to the result tables they need. The chain registry, monitor metadata, coverage, outbox, lease, and migration tables are managed by Parseon and can change with migrations. Use their HTTP equivalents for consumer access. A revision switch selects another physical table, with a different ABI column layout when the definition changes. Deletion drops the affected result tables. [Backup and restore procedures](operations.md)

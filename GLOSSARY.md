# Parseon

Parseon is a self-hosted EVM indexer that turns monitor definitions into queryable decoded results. The Parseon Cloud terms below describe the proposed hosted offering.

Indexing vocabulary (`Monitor`, `Chain`, `Worker`, `Cursor`, `Target`, `Filter`, `Storage`, `Sink`) lives in [`terminology.md`](./terminology.md). This glossary holds the product language that sits above that engine.

## Language

**Parseon**:
The indexing engine. Local, self-hosted, and cloud offerings are this engine in different operating modes.
_Avoid_: Cloud indexer, hosted fork, a different product with a different domain model

**Self-hosted Parseon**:
A deployment where the operator runs the engine and owns its chains, storage, and API. That operator may run it on a laptop or in their own cloud account.
_Avoid_: on-prem only, local-only

**Parseon Cloud**:
A hosted offering of the same engine. Customers use monitors and results without operating the Parseon process.
_Avoid_: defining the cloud offering as one dedicated Parseon process per user; treating it as a separate indexer

**Platform chain**:
A chain whose worker and block source are owned by the Parseon Cloud operator. Customers pick a `chain_id` for a monitor; they do not register RPC.
_Avoid_: tenant chain, per-user RPC as the default cloud path

**Overlap**:
Two monitors overlap when they share a chain and a target (address + function selector, or address + event topic0). Range and filter may still differ.
_Avoid_: duplicate, identical (those also require the same filter and range)

**Fact**:
One decoded call or event for a target, before any monitor filter. Identity is the chain, target, and on-chain identity of that call or log.
_Avoid_: entity (The Graph's mutable store record); MonitorResult (a filtered, per-monitor row)

**Filter**:
A predicate over a single fact: decoded parameters plus that call or event's own metadata. Evaluation does not depend on other facts, earlier blocks, or accumulated index state.
_Avoid_: mapping, handler, table-state filter, subgraph mapping

**Projection**:
Applying a monitor's filter and block range to facts to produce that monitor's results.
_Avoid_: grafting, reindex, mapping

**Grafting**:
The Graph's operation: copy a subgraph's entity store up to a block, then continue the new mappings from that block forward. History before the graft block stays as the *base* mappings computed it.
_Avoid_: using this word for Parseon filter catch-up or for sharing facts across monitors

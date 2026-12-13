"""Compare RPC-only and Etherscan-assisted historical indexing on an isolated database."""

import argparse
from collections import Counter
from contextlib import ExitStack
import hashlib
import json
import math
from pathlib import Path
import re
import time
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, SIGNATURE, identity
from etherscan_fixture import Explorer, History, KEY
from failover import enable, process
from run import binary_digest, database, http, replay_server, until, verified_coverage


TARGETS = {
    "event": dict(address=ADDRESS, signature=SIGNATURE, filter=dict(field="topics.from", op="eq", value=SENDER)),
    "call": dict(address=ADDRESS, signature="function claim()"),
    "address": dict(address=RECIPIENT, kind="address_activity"),
}
ASSISTED = "etherscan-v2+rpc"
FALLBACK = "json-rpc-fallback"


def sources(api):
    result = Counter()
    metrics = http(api + "/metrics")
    assert KEY not in metrics
    for fields, count in re.findall(r"^parseon_backfill_ranges_total\{([^}]+)\} (\d+)", metrics, re.M):
        labels = dict(re.findall(r'(\w+)="([^"]+)"', fields))
        assert int(labels["chain_id"]) == CHAIN_ID
        result[labels["target"] + "/" + labels["source"]] += int(count)
    return result


def explorer_options(args, endpoint, targets, page_size=1000):
    return dict(ETHERSCAN_API_KEY=KEY, ETHERSCAN_CHAINS=str(CHAIN_ID), ETHERSCAN_URL=endpoint,
                ETHERSCAN_TARGETS=",".join(targets), ETHERSCAN_REQUESTS_PER_SECOND=str(args.requests_per_second),
                ETHERSCAN_PAGE_SIZE=str(page_size))


def register(api, rpc, targets, end=None):
    http(api + "/chains", dict(rpc_url=rpc, enabled=False))
    routes = {}
    for target in targets:
        monitor = http(api + "/monitors", dict(chain_id=CHAIN_ID, start_block=1, end_block=end,
                                                **TARGETS[target]))
        routes[target] = f"/monitors/{monitor['id']}"
    return routes


def export(route, target, history):
    end = len(history.by_block)
    covered = verified_coverage(route, end)
    url = route + "/results?limit=31"
    page = http(url)
    rows = []
    while True:
        assert page["watermark"]["height"] == end and page["watermark"]["hash"] == identity("block", end)
        rows.extend(page["results"])
        if not page["next_cursor"]:
            break
        assert len(rows) <= len(history.transactions), "export repeated a page"
        page = http(url + "&cursor=" + page["next_cursor"])
    for row in rows:
        height = row["block_number"]
        assert row["block_hash"] == identity("block", height)
        assert history.by_block[height][row["transaction_index"]] == row["tx_hash"]
    if target == "event":
        assert [{k: row[k] for k in ("kind", "block_number", "tx_hash", "log_index", "params")}
                for row in rows] == history.expected_rows()
    else:
        expected = []
        for hashes in reversed(history.by_block.values()):
            for key in reversed(hashes):
                tx, receipt = history.transactions[key], history.receipts[key]
                if target == "call":
                    if tx["to"] == ADDRESS and receipt["status"] == "0x1":
                        expected.append(key)
                elif tx["from"] == RECIPIENT or receipt["logs"]:
                    expected.append(key)
        assert [row["tx_hash"] for row in rows] == expected
        if target == "address":
            for row in rows:
                receipt = history.receipts[row["tx_hash"]]
                assert row["succeeded"] == (receipt["status"] == "0x1")
                assert [log["log_index"] for log in row["logs"]] == [
                    int(log["logIndex"], 16) for log in receipt["logs"]]
    assert rows
    return rows, len(covered)


def restart(stack, args, storage, rpc, env, api, proc, routes, explorer):
    assert explorer.waiting.wait(30), ("second explorer range never started", explorer.errors)
    enable(f"{api}/chains/{CHAIN_ID}", False)
    explorer.release.set()
    checkpoint = explorer.restart_at
    for path in routes.values():
        assert http(api + path)["cursor"] == checkpoint
        verified_coverage(api + path, checkpoint)
    initial = sources(api)
    assert initial["event/" + ASSISTED] == initial["transactions/" + ASSISTED] == 1, initial
    proc.terminate()
    assert proc.wait(timeout=15) == 0
    api, _ = process(stack, args.binary, storage, rpc, extra_env=env)
    for path in routes.values():
        assert http(api + path)["cursor"] == checkpoint
    return api, initial, len(explorer.requests)


def replay(args, storage, history, targets, assisted, restart_at=None):
    end = len(history.by_block)
    explorer = Explorer(history, restart_at)
    with ExitStack() as stack:
        rpc, counters, methods, *_ = stack.enter_context(replay_server(history, False))
        env = dict(DEFAULT_BATCH_SIZE=str(restart_at or end), POLL_INTERVAL_MS="1000")
        if assisted:
            env.update(explorer_options(args, stack.enter_context(explorer.serve()), targets,
                                        3 if restart_at else 1000))
        api, proc = process(stack, args.binary, storage, rpc, extra_env=env)
        routes = register(api, rpc, targets, end)
        initial = Counter()
        counters.clear()
        methods.clear()
        assert not explorer.requests
        start = time.monotonic()
        enable(f"{api}/chains/{CHAIN_ID}", True)
        if assisted and restart_at:
            api, initial, resumed = restart(stack, args, storage, rpc, env, api, proc, routes, explorer)
            enable(f"{api}/chains/{CHAIN_ID}", True)
        while not all(http(api + path)["completed"] for path in routes.values()):
            if explorer.errors or time.monotonic() - start > 90:
                raise RuntimeError((explorer.errors, http(api + "/status")))
            time.sleep(0.005)
        elapsed = time.monotonic() - start
        assert not explorer.errors, explorer.errors
        requests = len(explorer.requests)
        costs = dict(etherscan_quota_units=requests, rpc_elements=sum(methods.values()))
        if args.rpc_price is not None:
            costs["priced_total"] = requests * args.etherscan_price + costs["rpc_elements"] * args.rpc_price
        ranges = initial + sources(api)
        accounting = dict(seconds=round(elapsed, 4), cost=costs, ranges=dict(ranges),
                          rpc=dict(requests=counters["requests"], methods=dict(methods),
                                   response_bytes=counters["response_bytes"]),
                          etherscan=dict(requests=requests, response_bytes=explorer.response_bytes,
                                         actions=dict(Counter(q["action"] for q in explorer.requests))))
        if assisted and restart_at:
            queries = [q for q in explorer.requests[resumed:] if q["action"] != "eth_blockNumber"]
            assert min(int(q.get("fromblock") or q["startblock"]) for q in queries) == restart_at + 1
            assert {"getLogs", "txlist", "tokentx"} <= {
                q["action"] for q in explorer.requests if q.get("page") == "2"}
            assert set(explorer.faults) == {"response_limit", "ambiguous_empty", "bad_log_position", "lag",
                                            "missing_terminal_transaction"}, explorer.faults
            for target in ("event", "transactions"):
                assert ranges[target + "/" + ASSISTED] == 2 and ranges[target + "/" + FALLBACK] == 3, ranges
            accounting.update(restart_cursor=restart_at, injected_faults=dict(explorer.faults))
        exports = {}
        accounting["coverage_spans"] = {}
        for target, path in routes.items():
            exports[target], accounting["coverage_spans"][target] = export(api + path, target, history)
        with urlopen(Request(f"{api}/chains/{CHAIN_ID}", method="DELETE"), timeout=15) as response:
            assert response.status == 204
        return exports, accounting


def compare(args, storage, density, targets):
    mixed = density == "restart"
    history = History(320 if mixed else args.heights, 1 if density == "dense" else 32, args.latency_ms / 1000)
    boundary = 64 if mixed else None
    baseline, rpc = replay(args, storage, history, targets, False, boundary)
    candidate, assisted = replay(args, storage, history, targets, True, boundary)
    assert candidate == baseline, (density, targets, "ordered exports differ")
    actions = assisted["etherscan"]["actions"]
    assert actions["eth_blockNumber"]
    if "event" in targets:
        assert actions["getLogs"] and assisted["ranges"]["event/" + ASSISTED]
    if "address" in targets:
        assert all(actions[name] for name in ("tokentx", "tokennfttx", "token1155tx"))
    if "address" in targets or "call" in targets:
        assert actions["txlist"]
        if density == "sparse":
            assert assisted["ranges"]["transactions/" + ASSISTED]
            assert assisted["rpc"]["requests"] < rpc["rpc"]["requests"]
        if density == "dense":
            assert assisted["ranges"]["transactions/" + FALLBACK]
    digest = hashlib.sha256(json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return dict(density=density, targets=targets, heights=len(history.by_block),
                rows={k: len(v) for k, v in candidate.items()}, result_digest=digest,
                rpc_only=rpc, etherscan_enabled=assisted)


def live_finality(args, storage):
    history = History(69, 32, 0)
    history.head = 63
    history.tip_distance = 256
    explorer = Explorer(history)
    with ExitStack() as stack:
        rpc, _, methods, *_ = stack.enter_context(replay_server(history, False))
        env = explorer_options(args, stack.enter_context(explorer.serve()), TARGETS)
        api, _ = process(stack, args.binary, storage, rpc, extra_env=env)
        routes = register(api, rpc, TARGETS)
        enable(f"{api}/chains/{CHAIN_ID}", True)
        for height in range(63, 70):
            history.head = height
            until(lambda: all(http(api + path)["cursor"] == height for path in routes.values()),
                  15, f"live cursors at finalized height {height}")
        counts = {target: len(export(api + path, target, history)[0]) for target, path in routes.items()}
        assert not explorer.requests, explorer.requests
        assert methods["eth_getLogs"] and methods["eth_getBlockReceipts"]
        return dict(first_finalized=63, last_finalized=history.head, tip_distance=history.tip_distance,
                    rows=counts, etherscan_requests=len(explorer.requests))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--heights", type=int, default=128)
    parser.add_argument("--latency-ms", type=float, default=3, help="Delay per JSON-RPC method or explorer GET")
    parser.add_argument("--requests-per-second", type=int, default=30)
    parser.add_argument("--rpc-price", type=float, help="Operator price per JSON-RPC method")
    parser.add_argument("--etherscan-price", type=float, help="Operator price per explorer request in the same currency")
    args = parser.parse_args()
    if args.heights < 64 or not 1 <= args.requests_per_second <= 30:
        parser.error("use at least 64 heights and between 1 and 30 requests per second")
    if (args.rpc_price is None) != (args.etherscan_price is None):
        parser.error("supply both prices for a monetary estimate")
    if any(v is not None and (not math.isfinite(v) or v < 0)
           for v in (args.latency_ms, args.rpc_price, args.etherscan_price)):
        parser.error("latency and prices must be finite and nonnegative")
    args.binary = args.binary.resolve(strict=True)
    with database(args.storage) as (storage, _):
        profiles = [compare(args, storage, density, [target])
                    for density in ("sparse", "dense") for target in TARGETS]
        recovery = compare(args, storage, "restart", list(TARGETS))
        live = live_finality(args, storage)
    print(json.dumps(dict(storage=args.storage, binary_sha256=binary_digest(args.binary), profiles=profiles,
                          recovery=recovery, live=live, latency_ms=args.latency_ms,
                          requests_per_second=args.requests_per_second,
                          rpc_price=args.rpc_price, etherscan_price=args.etherscan_price), sort_keys=True, indent=2))

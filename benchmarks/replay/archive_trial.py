"""Compare SQD finalized ERC-20 logs to every receipt of each pinned block."""

import argparse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import os
from pathlib import Path
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from corpus import TRANSFER

DATASETS = {
    "ethereum-mainnet": (1, "https://ethereum-rpc.publicnode.com", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
    "base-mainnet": (8453, "https://base-rpc.publicnode.com", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"),
}


def post(url, payload):
    req = Request(url, data=json.dumps(payload).encode(),
                  headers={"Content-Type": "application/json", "User-Agent": "parseon-replay/1"})
    for attempt in range(4):
        try:
            with urlopen(req, timeout=45) as response:
                return response.read()
        except HTTPError as error:
            if attempt == 3 or error.code not in (408, 429, 500, 502, 503, 504, 529):
                raise
            retry_after = error.headers.get("Retry-After", "")
            delay = 2**attempt
            if retry_after.isdigit():
                delay = int(retry_after)
            elif retry_after:
                try:
                    delay = max(0, parsedate_to_datetime(retry_after).timestamp() - time.time())
                except (ValueError, TypeError, OverflowError):
                    pass
            if delay > 60:
                raise
            time.sleep(delay)
        except (URLError, TimeoutError, ConnectionError):
            if attempt == 3:
                raise
            time.sleep(2**attempt)


def digest(values):
    return hashlib.sha256(json.dumps(values, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def full_receipt_sample(rpc, start, end, contract):
    expected = []
    anchors = []
    parents = []
    for height in range(start, end + 1):
        block = rpc("eth_getBlockByNumber", hex(height), True)
        if int(block["number"], 16) != height or (anchors and block["parentHash"] != anchors[-1]):
            raise ValueError("inconsistent RPC branch")
        receipts = rpc("eth_getBlockReceipts", hex(height))
        txs = [tx["hash"] for tx in block["transactions"]]
        if len(receipts) != len(txs) or {r["transactionHash"] for r in receipts} != set(txs):
            raise ValueError("incomplete RPC receipts")
        anchors.append(block["hash"])
        parents.append(block["parentHash"])
        for receipt in receipts:
            if receipt["blockHash"] != block["hash"]:
                raise ValueError("receipt branch mismatch")
            for log in receipt["logs"]:
                if log["address"].lower() == contract and log["topics"][:1] == [TRANSFER]:
                    index = int(log["transactionIndex"], 16)
                    if txs[index] != log["transactionHash"] or log["blockHash"] != block["hash"]:
                        raise ValueError("RPC log identity mismatch")
                    expected.append([height, index, int(log["logIndex"], 16), log["transactionHash"],
                                     log["address"].lower(), log["topics"], log["data"]])
    return expected, anchors, parents


def trial(dataset, start, end):
    chain, rpc_url, contract = DATASETS[dataset]
    rpc_url = os.getenv("TRIAL_RPC_URL", rpc_url)
    rpc_methods = {}
    rpc_bytes = 0

    def rpc(method, *params):
        nonlocal rpc_bytes
        raw = post(rpc_url, dict(jsonrpc="2.0", id=1, method=method, params=params))
        rpc_methods[method] = rpc_methods.get(method, 0) + 1
        rpc_bytes += len(raw)
        data = json.loads(raw)
        if "error" in data or data.get("result") is None:
            raise RuntimeError(f"{method} returned an error or missing data")
        return data["result"]

    if int(rpc("eth_chainId"), 16) != chain:
        raise ValueError("RPC chain mismatch")
    observed_at = datetime.now(timezone.utc).isoformat()
    head = rpc("eth_getBlockByNumber", "finalized", False)
    req = Request(f"https://portal.sqd.dev/datasets/{dataset}/finalized-head",
                  headers={"User-Agent":"parseon-replay/1"})
    with urlopen(req, timeout=15) as response:
        archive_head = json.load(response)
    archive_lag = int(head["number"], 16) - archive_head["number"]
    if int(head["number"], 16) < end:
        raise ValueError("range above finalized head")
    started = time.monotonic()
    expected, anchors, _ = full_receipt_sample(rpc, start, end, contract)
    rpc_seconds = time.monotonic() - started
    query = dict(type="evm", fromBlock=start, toBlock=end, includeAllBlocks=True,
                 fields={"block": dict(number=True, hash=True, parentHash=True),
                         "log": dict(transactionIndex=True, logIndex=True, transactionHash=True,
                                     address=True, topics=True, data=True)},
                 logs=[dict(address=[contract], topic0=[TRANSFER])])
    archive_rows = []
    archive_anchors = []
    pages = 0
    size = 0
    started = time.monotonic()
    while query["fromBlock"] <= end:
        raw = post(f"https://portal.sqd.dev/datasets/{dataset}/finalized-stream", query)
        pages += 1
        size += len(raw)
        before = query["fromBlock"]
        for line in raw.splitlines():
            if not line.strip():
                continue
            block = json.loads(line)
            header = block["header"]
            if header["number"] != query["fromBlock"] or header["number"] > end:
                raise ValueError("archive returned a gap or repeated height")
            if archive_anchors and header["parentHash"] != archive_anchors[-1]:
                raise ValueError("archive branch mismatch")
            archive_anchors.append(header["hash"])
            query["fromBlock"] += 1
            for log in block.get("logs", []):
                archive_rows.append([header["number"], log["transactionIndex"], log["logIndex"],
                                     log["transactionHash"], log["address"].lower(), log["topics"], log["data"]])
        if query["fromBlock"] == before:
            raise ValueError("archive returned no verified coverage")
    if anchors != archive_anchors or sorted(archive_rows) != sorted(expected):
        raise AssertionError("archive data diverges from full receipts")
    return dict(chain_id=chain, dataset=dataset, first=start, last=end, anchors=anchors, rows=len(expected),
                observed_at=observed_at, rpc_finalized=int(head["number"],16),
                archive_finalized=archive_head["number"], rpc_minus_archive_heights=archive_lag,
                digest=digest(sorted(expected)), rpc_bytes=rpc_bytes, archive_bytes=size, archive_pages=pages,
                rpc_methods=rpc_methods, rpc_seconds=round(rpc_seconds, 3),
                archive_seconds=round(time.monotonic()-started, 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=DATASETS)
    parser.add_argument("--start", type=int)
    parser.add_argument("--end", type=int)
    args = parser.parse_args()
    fixture = "archive-ethereum.json" if args.dataset == "ethereum-mainnet" else "archive-base.json"
    reference = json.loads((Path(__file__).parent / "measurements" / fixture).read_text())
    if (args.start is None) != (args.end is None):
        parser.error("specify both --start and --end")
    if args.start is None:
        args.start, args.end = reference["first"], reference["last"]
    if not 0 <= args.start <= args.end:
        parser.error("invalid inclusive block range")
    result = trial(args.dataset, args.start, args.end)
    if (args.start, args.end) == (reference["first"], reference["last"]):
        if any(result[key] != reference[key] for key in ("anchors", "rows", "digest")):
            raise AssertionError("independent result differs from the pinned trial")
    print(json.dumps(result, sort_keys=True))

"""Replay full transaction blocks with dense successful and reverted ERC-20 calls."""

import argparse
from collections import Counter
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
import time

from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, Corpus, identity
from failover import monitor, process
from run import database, database_sample, http, process_sample, replay_server, until, verified_coverage


SELECTOR = "0xa9059cbb"
WIDTH = 64
DEFAULT_HEIGHTS = 512
PINNED_CORPUS = "aa3cb8f0161098a9db89cfa20f8519f0c5d89f325d9628454c2619088152816f"
PINNED_RESULTS = "ec68a3275e07b405e7938db8d08bb97524e8dff44c452bad96a054c8726777ce"
SIGNATURE = "function transfer(address recipient,uint256 amount)"


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class CallCorpus(Corpus):
    def __init__(self, heights):
        super().__init__(heights, 1)
        for height, hashes in self.by_block.items():
            first, = hashes
            tx = self.transactions.pop(first)
            receipt = self.receipts.pop(first)
            hashes.clear()
            for index in range(WIDTH):
                tx_hash = identity(f"dense-call-{index}", height)
                creation = index % 16 == 0
                candidate = (index == 1 if height % 16 == 0 else index % 8 not in (0, 7))
                address = None if creation else RECIPIENT if index % 8 == 7 else ADDRESS
                selector = SELECTOR if candidate or address == RECIPIENT else "0x095ea7b3"
                recipient = RECIPIENT if index % 2 else SENDER
                amount = 2**256 - 1 - (height * WIDTH + index)
                sender = SENDER if index % 3 else RECIPIENT
                data = "0x60006000" if creation else selector + recipient[2:].zfill(64) + f"{amount:064x}"
                self.transactions[tx_hash] = dict(
                    tx, hash=tx_hash, to=address, input=data, transactionIndex=hex(index),
                    nonce=hex(height * WIDTH + index), **{"from": sender})
                self.receipts[tx_hash] = dict(
                    receipt, transactionHash=tx_hash, transactionIndex=hex(index), to=address,
                    status=hex(int(index % 8 != 6)), contractAddress=ADDRESS if creation else None,
                    cumulativeGasUsed=hex((index + 1) * 21000), logs=[], **{"from": sender})
                hashes.append(tx_hash)

    def block(self, height, full):
        block = super().block(height, full)
        if block is not None:
            block["gasUsed"] = hex(len(block["transactions"]) * 21000)
        return block


def oracle(corpus):
    counts = Counter()
    digest = hashlib.sha256()
    rows = []
    previous = identity("block", 0)
    for height in range(1, corpus.head + 1):
        block = corpus.rpc("eth_getBlockByNumber", [hex(height), True])
        assert block["hash"] == identity("block", height) and block["parentHash"] == previous
        previous = block["hash"]
        digest.update(encoded(block))
        for index, tx in enumerate(block["transactions"]):
            receipt = corpus.rpc("eth_getTransactionReceipt", [tx["hash"]])
            digest.update(encoded(receipt))
            assert int(tx["transactionIndex"], 16) == int(receipt["transactionIndex"], 16) == index
            assert receipt["blockHash"] == tx["blockHash"] == block["hash"]
            assert receipt["transactionHash"] == tx["hash"]
            counts["transactions"] += 1
            if tx["to"] is None:
                counts["creations"] += 1
                continue
            data = tx["input"]
            if tx["to"] != ADDRESS or data[:10] != SELECTOR:
                counts["other_calls"] += 1
                continue
            if int(receipt["status"], 16) == 0:
                counts["reverted_candidates"] += 1
                continue
            assert len(data) == 138
            counts["successful_candidates"] += 1
            rows.append(dict(kind="call", block_number=height, block_hash=block["hash"],
                             transaction_index=index, tx_hash=tx["hash"], generation=0,
                             params=dict(recipient="0x" + data[34:74], amount=str(int(data[74:], 16))),
                             **{"from": tx["from"]}))
    rows.reverse()
    return rows, counts, digest.hexdigest()


def run(binary, storage, heights):
    corpus = CallCorpus(heights)
    expected, counts, corpus_digest = oracle(corpus)
    result_digest = hashlib.sha256(encoded(expected)).hexdigest()
    if heights == DEFAULT_HEIGHTS:
        assert corpus_digest == PINNED_CORPUS and result_digest == PINNED_RESULTS
    with ExitStack() as stack:
        url, container = stack.enter_context(database(storage))
        source, counters, methods, *_ = stack.enter_context(replay_server(corpus, False))
        api, proc = process(stack, binary, url, source)
        http(api + "/chains", dict(rpc_url=source))
        before_size, before_wal, before_db_cpu = database_sample(storage, container)
        before_cpu, _ = process_sample(proc.pid)
        started = time.monotonic()
        route = monitor(api, SIGNATURE, end_block=heights)
        until(lambda: http(route)["completed"], 180, "publishing dense call range")
        seconds = time.monotonic() - started
        cpu, rss = process_sample(proc.pid)
        size, wal, db_cpu = database_sample(storage, container)
        metrics = http(api + "/metrics")
        strategies = {}
        for match in re.finditer(r"^parseon_rpc_operations_total\{([^}]+)\} (\d+)$", metrics, re.M):
            labels = dict(re.findall(r'(\w+)="([^"]+)"', match[1]))
            if labels["operation"] == "receipts":
                assert labels["outcome"] == "success", labels
                strategies[labels["strategy"]] = int(match[2])
        assert strategies, metrics
        accounting = dict(rpc_methods=dict(methods), rpc_elements=sum(methods.values()), **counters)
        spans = verified_coverage(route, heights)
        rows = []
        cursor = ""
        while True:
            page = http(route + "/results?limit=200" + cursor)
            assert page["watermark"]["hash"] == identity("block", heights)
            rows.extend(page["results"])
            if not page["next_cursor"]:
                break
            assert len(rows) <= len(expected)
            cursor = "&cursor=" + page["next_cursor"]
        if rows != expected:
            for index, (actual, wanted) in enumerate(zip(rows, expected)):
                if actual != wanted:
                    raise AssertionError(f"mismatched row {index}: {actual} != {wanted}")
            raise AssertionError(f"expected {len(expected)} calls, received {len(rows)}")
        assert not http(route + "/exceptions")["items"] and not http(route + "/rejections")["items"]
        return dict(storage=storage, heights=heights, transactions_per_block=WIDTH, **counts,
                    genesis=identity("block", 0), end_hash=identity("block", heights), corpus_sha256=corpus_digest,
                    result_sha256=result_digest,
                    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    commit_spans=len(spans), receipt_strategies=strategies, **accounting,
                    first_block_matched_indices=[r["transaction_index"] for r in reversed(rows) if r["block_number"] == 1],
                    seconds=round(seconds, 4), rows_per_second=round(len(rows) / seconds, 2),
                    indexer_cpu_seconds=round(cpu - before_cpu, 3), indexer_peak_rss_kib=rss,
                    db_cpu_seconds=round((db_cpu - before_db_cpu) / 1e6, 3), db_growth_bytes=size - before_size,
                    db_wal_bytes=wal - before_wal if wal is not None else None)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    p.add_argument("--heights", type=int, default=DEFAULT_HEIGHTS)
    args = p.parse_args()
    if args.heights < 1:
        p.error("--heights must be positive")
    print(json.dumps(run(args.binary.resolve(strict=True), args.storage, args.heights), sort_keys=True))

"""Measure address activity publication against a deterministic full-receipt scan."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import math
from pathlib import Path
import statistics
import time

from address_fixture import words
from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, TRANSFER, Corpus, identity
from failover import enable, process
from run import binary_digest, database, http, replay_server, until, verified_coverage


WALLETS = [f"0x{0xa000 + index:040x}" for index in range(8)]
OTHER = "0x" + "66" * 20
ROLE_ORDER = ["sender", "recipient", "emitter", "token_from", "token_to"]


class AddressBenchmark(Corpus):
    def __init__(self, heights, samples, busy, block_receipts):
        super().__init__(heights + samples, 1)
        self.head = heights
        self.block_receipts = block_receipts
        for height, hashes in self.by_block.items():
            original, = hashes
            tx = self.transactions.pop(original)
            receipt = self.receipts.pop(original)
            hashes.clear()
            if not busy and height <= heights and height % 8:
                continue
            next_log = 0
            for index in range(24 if busy else len(WALLETS)):
                wallet = WALLETS[index % len(WALLETS)] if index < 2 * len(WALLETS) else OTHER
                mode = (height + index // len(WALLETS)) % 4
                tx_hash = identity(f"address-benchmark-{index}", height)
                position = dict(transactionIndex=hex(index))
                sender = wallet if mode in (0, 2) else SENDER
                recipient = wallet if mode == 0 else RECIPIENT
                logs = []
                if mode in (1, 3):
                    for emitter in ([ADDRESS] if mode == 1 else [wallet, ADDRESS]):
                        logs.append(dict(receipt["logs"][0], **position, transactionHash=tx_hash,
                                         address=emitter, logIndex=hex(next_log),
                                         topics=[TRANSFER, words(SENDER), words(wallet)],
                                         data=words(height + index)))
                        next_log += 1
                fields = {"from": sender, "to": recipient}
                self.transactions[tx_hash] = dict(tx, **position, **fields, hash=tx_hash,
                                                   value=hex(height + index) if mode in (0, 2) else "0x0")
                self.receipts[tx_hash] = dict(receipt, **position, **fields, transactionHash=tx_hash,
                                              status="0x0" if mode == 2 else "0x1", logs=logs,
                                              cumulativeGasUsed=hex((index + 1) * 21000))
                hashes.append(tx_hash)

    def block(self, height, full):
        block = super().block(height, full)
        if block is not None:
            block["gasUsed"] = hex(len(block["transactions"]) * 21000)
        return block

    def rpc(self, method, params):
        if method == "eth_getBlockReceipts" and not self.block_receipts:
            raise ValueError("method not supported")
        return super().rpc(method, params)


def oracle(corpus, wallets):
    rows = {wallet: [] for wallet in wallets}
    previous_hash = identity("block", 0)
    for height in range(1, corpus.head + 1):
        block = corpus.rpc("eth_getBlockByNumber", [hex(height), True])
        assert block["parentHash"] == previous_hash and block["hash"] == identity("block", height)
        previous_hash = block["hash"]
        next_log = 0
        for index, tx in enumerate(block["transactions"]):
            receipt = corpus.rpc("eth_getTransactionReceipt", [tx["hash"]])
            assert tx["blockHash"] == receipt["blockHash"] == block["hash"]
            assert int(tx["transactionIndex"], 16) == int(receipt["transactionIndex"], 16) == index
            assert tx["hash"] == receipt["transactionHash"]
            logs = []
            for raw in receipt["logs"]:
                assert raw["blockHash"] == block["hash"] and raw["transactionHash"] == tx["hash"]
                assert int(raw["transactionIndex"], 16) == index and int(raw["logIndex"], 16) == next_log
                signature, sender, recipient = raw["topics"]
                assert signature == TRANSFER and len(raw["data"]) == 66
                token = dict(standard="erc20", event="Transfer", values=[str(int(raw["data"], 16))],
                             participants=dict(token_from="0x" + sender[-40:], token_to="0x" + recipient[-40:]))
                logs.append((raw, token, next_log))
                next_log += 1
            for wallet in wallets:
                roles = {role for role, address in [("sender", tx["from"]), ("recipient", tx["to"])]
                         if address == wallet}
                matched = []
                for raw, token, log_index in logs:
                    by_role = dict(token["participants"], emitter=raw["address"])
                    log_roles = [role for role in ROLE_ORDER if by_role.get(role) == wallet]
                    if log_roles:
                        roles.update(log_roles)
                        matched.append(dict(log_index=log_index, emitter=raw["address"], topics=raw["topics"],
                                            data=raw["data"], roles=log_roles, token=token))
                if roles:
                    rows[wallet].append(dict(kind="address_activity", block_number=height, block_hash=block["hash"],
                                             block_timestamp=int(block["timestamp"], 16),
                                             tx_hash=tx["hash"], transaction_index=index, generation=0,
                                             to=tx["to"], value_wei=str(int(tx["value"], 16)),
                                             succeeded=receipt["status"] == "0x1", logs=matched,
                                             roles=[role for role in ROLE_ORDER if role in roles], **{"from": tx["from"]}))
    return {wallet: list(reversed(items)) for wallet, items in rows.items()}


def export(route, height, expected):
    url = route + "/results?limit=200"
    page = http(url)
    rows = []
    while True:
        assert page["watermark"]["hash"] == identity("block", height)
        rows.extend(page["results"])
        if not page["next_cursor"]:
            break
        assert len(rows) < len(expected), "export repeated a page"
        page = http(url + "&cursor=" + page["next_cursor"])
    assert len(rows) == len(expected), (len(rows), len(expected))
    for actual, wanted in zip(rows, expected):
        assert actual == wanted, (actual, wanted)
    return rows


def accounting(counters, methods, before_counters, before_methods):
    delta = counters.copy() - before_counters
    by_method = methods.copy() - before_methods
    return dict(requests=delta["requests"], response_bytes=delta["response_bytes"],
                rpc_elements=sum(by_method.values()), rpc_methods=dict(by_method))


def profile(binary, storage, heights, samples, poll_ms, busy, wallets, block_receipts):
    corpus = AddressBenchmark(heights, samples, busy, block_receipts)
    with ExitStack() as stack:
        url, _ = stack.enter_context(database(storage))
        source, counters, methods, *_ = stack.enter_context(replay_server(corpus, False))
        api, _ = process(stack, binary, url, source, extra_env={"POLL_INTERVAL_MS": str(poll_ms)})
        http(api + "/chains", dict(rpc_url=source, enabled=False))
        routes = {}
        for wallet in wallets:
            monitor = http(api + "/monitors", dict(chain_id=CHAIN_ID, kind="address_activity",
                           address=wallet, start_block=1))
            routes[wallet] = f"{api}/monitors/{monitor['id']}"

        before_counters, before_methods = counters.copy(), methods.copy()
        started = time.monotonic()
        enable(f"{api}/chains/{CHAIN_ID}", True)
        until(lambda: all(http(route)["cursor"] == heights for route in routes.values()),
              90, "address monitors catch up to initial finality")
        catchup = accounting(counters, methods, before_counters, before_methods)
        catchup["seconds"] = round(time.monotonic() - started, 4)

        before_counters, before_methods = counters.copy(), methods.copy()
        lags = []
        for height in range(heights + 1, heights + samples + 1):
            started = time.monotonic()
            corpus.head = height
            pending = set(routes.values())
            while pending:
                for route in tuple(pending):
                    rows = http(route + "/results?limit=1")["results"]
                    if rows and rows[0]["block_number"] == height:
                        assert rows[0]["block_hash"] == identity("block", height)
                        pending.remove(route)
                if pending:
                    if time.monotonic() - started > 15:
                        raise TimeoutError(f"address monitors have no results at finalized block {height}")
                    time.sleep(0.005)
            lags.append(round((time.monotonic() - started) * 1000, 3))
        live = accounting(counters, methods, before_counters, before_methods)
        live.update(lag_ms=lags, median_ms=statistics.median(lags), p95_ms=sorted(lags)[math.ceil(samples * 0.95) - 1])

        expected = oracle(corpus, wallets)
        exports = {}
        for wallet, route in routes.items():
            verified_coverage(route, corpus.head)
            exports[wallet] = export(route, corpus.head, expected[wallet])
        digest = hashlib.sha256(json.dumps(exports, sort_keys=True).encode()).hexdigest()
        return dict(density="busy" if busy else "sparse", addresses=len(wallets),
                    transactions=len(corpus.transactions), results=sum(map(len, exports.values())),
                    result_digest=digest, catchup=catchup, live=live)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--heights", type=int, default=128)
    parser.add_argument("--samples", type=int, default=12)
    parser.add_argument("--poll-ms", type=int, default=100)
    parser.add_argument("--block-receipts", action="store_true", help="Serve whole-block receipts")
    args = parser.parse_args()
    if args.heights < 8 or args.samples < 1 or args.poll_ms < 1:
        parser.error("heights must be at least eight and samples and poll interval must be positive")
    binary = args.binary.resolve(strict=True)
    profiles = [profile(binary, args.storage, args.heights, args.samples, args.poll_ms, busy, wallets,
                        args.block_receipts) for busy in (False, True) for wallets in (WALLETS[:1], WALLETS)]
    print(json.dumps(dict(storage=args.storage, binary_sha256=binary_digest(binary), initial_heights=args.heights,
                          live_heights=args.samples, poll_ms=args.poll_ms, block_receipts=args.block_receipts,
                          profiles=profiles), indent=2, sort_keys=True))

"""Serve the seven finalized blocks from the README address activity quickstart."""

import argparse
from collections import Counter
import threading

from corpus import ADDRESS, RECIPIENT, SENDER, TRANSFER, Corpus, identity
from run import replay_server

APPROVAL = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"
APPROVAL_FOR_ALL = "0x17307eab39ab6107e8899845ad3d59bd9653f200f220920489ca2b5937696c31"
SINGLE = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
BATCH = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"
EVENT_EMITTER = "0x" + "55" * 20


def words(*items):
    return "0x" + "".join(f"{int(item, 16) if isinstance(item, str) else item:064x}" for item in items)


class ActivityCorpus(Corpus):
    def __init__(self):
        super().__init__(7, 1)
        self.missing = None
        self.wrong_position = False
        self.fallback = False
        self.block_reads = Counter()
        self.receipt_reads = Counter()
        for height in range(1, 8):
            tx_hash = identity("transaction", height)
            tx, receipt = self.transactions[tx_hash], self.receipts[tx_hash]
            receipt["logs"] = []
            tx["to"] = RECIPIENT
            if height == 2:
                tx.update({"from": ADDRESS, "to": ADDRESS})
                self.log(height, ADDRESS, [], "0x1234")
                self.log(height, SENDER, [TRANSFER, words(ADDRESS), words(ADDRESS)], words(5))
                self.log(height, ADDRESS, [TRANSFER, words(ADDRESS)], "0x12")
            elif height == 3:
                tx["to"] = None
                receipt["contractAddress"] = ADDRESS
                failed = identity("failed-creation", height)
                self.by_block[height].append(failed)
                self.transactions[failed] = dict(tx, hash=failed, transactionIndex="0x1")
                self.receipts[failed] = dict(receipt, transactionHash=failed, transactionIndex="0x1",
                                             status="0x0", to=None, logs=[])
            elif height == 4:
                tx.update({"from": ADDRESS, "input": "0x12345678"})
                receipt["status"] = "0x0"
            elif height == 5:
                pair = [words(RECIPIENT), words(ADDRESS)]
                self.log(height, SENDER, [APPROVAL, *pair], words(100))
                self.log(height, SENDER, [TRANSFER, *pair, words(77)], "0x")
                self.log(height, SENDER, [APPROVAL, *pair, words(77)], "0x")
                self.log(height, SENDER, [APPROVAL_FOR_ALL, *pair], words(1))
                self.log(height, SENDER, [SINGLE, words(ADDRESS), *pair], words(9, 10))
                self.log(height, SENDER, [BATCH, words(ADDRESS), *pair],
                         words(64, 160, 2, 1, 2, 2, 12, 14))
                second = identity("second", height)
                self.by_block[height].append(second)
                self.transactions[second] = dict(tx, hash=second, transactionIndex="0x1", to=ADDRESS)
                self.receipts[second] = dict(receipt, transactionHash=second,
                                             transactionIndex="0x1", to=ADDRESS, logs=[])
            elif height == 6:
                self.log(height, SENDER, [TRANSFER, words(ADDRESS), words(RECIPIENT)], "0x12")
                self.log(height, SENDER, [APPROVAL_FOR_ALL, words(ADDRESS), words(RECIPIENT)], words(2))
                self.log(height, SENDER, [BATCH, words(ADDRESS), words(RECIPIENT), words(ADDRESS)], words(1))
            elif height == 7:
                tx.update(to=ADDRESS, value="0x2a")
            if height in (6, 7):
                self.log(height, EVENT_EMITTER, [TRANSFER, words(SENDER), words(RECIPIENT)], words(height))
            receipt.update({"to": tx["to"], "from": tx["from"]})
        self.by_block[1] = []

    def log(self, height, emitter, topics, data):
        tx_hash = identity("transaction", height)
        logs = self.receipts[tx_hash]["logs"]
        logs.append(dict(blockNumber=hex(height), blockHash=identity("block", height),
                         transactionIndex="0x0", transactionHash=tx_hash, logIndex=hex(len(logs)),
                         address=emitter, topics=topics, data=data, removed=False))

    def rpc(self, method, params):
        if method == "eth_getBlockReceipts":
            if self.fallback:
                raise ValueError("method not supported")
            height = int(params[0], 16)
            self.receipt_reads[height] += 1
            if self.missing == height:
                return []
            rows = super().rpc(method, params)
            return [dict(row, logs=list(reversed(row["logs"]))) for row in reversed(rows)]
        elif method == "eth_getTransactionReceipt":
            if self.missing is not None and params[0] == identity("transaction", self.missing):
                return None
            if self.wrong_position and params[0] == identity("transaction", 6):
                return dict(self.receipts[params[0]], transactionIndex="0x1")
        elif method == "eth_getBlockByNumber" and params[1]:
            self.block_reads[int(params[0], 16)] += 1
        return super().rpc(method, params)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18545)
    args = parser.parse_args()
    with replay_server(ActivityCorpus(), False, port=args.port) as (url, *_):
        print(f"Chain 31337 at {url}, finalized blocks 1 through 7", flush=True)
        try:
            threading.Event().wait()
        except KeyboardInterrupt:
            pass

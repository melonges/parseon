"""Deterministic finalized chain with a sparse ERC-20 transfer workload."""

import hashlib

CHAIN_ID = 31337
ADDRESS = "0x" + "11" * 20
SENDER = "0x" + "22" * 20
RECIPIENT = "0x" + "33" * 20
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
SIGNATURE = "event Transfer(address indexed from, address indexed to, uint256 value)"
ZERO = "0x" + "00" * 32
BLOOM = "0x" + "00" * 256


def identity(kind, height):
    return "0x" + hashlib.sha256(f"parseon-replay-v1/{kind}/{height}".encode()).hexdigest()


class Corpus:
    def __init__(self, heights, stride, matches_per_block=1):
        self.head = heights
        self.tip_distance = 0
        self.receipts = {}
        self.transactions = {}
        self.by_block = {}
        for height in range(stride, heights + 1, stride):
            block_hash = identity("block", height)
            tx_hash = identity("transaction", height)
            position = dict(blockNumber=hex(height), blockHash=block_hash, transactionIndex="0x0")
            log = dict(
                **position, transactionHash=tx_hash, logIndex="0x1", removed=False,
                address=ADDRESS, topics=[TRANSFER, "0x" + SENDER[2:].zfill(64),
                                         "0x" + RECIPIENT[2:].zfill(64)],
                data=f"0x{height:064x}",
            )
            logs = [dict(log, address=RECIPIENT, logIndex="0x0")]
            logs.extend(dict(log, logIndex=hex(index)) for index in range(1, matches_per_block + 1))
            self.receipts[tx_hash] = dict(
                **position, transactionHash=tx_hash, status="0x1", type="0x0",
                cumulativeGasUsed="0x5208", gasUsed="0x5208", effectiveGasPrice="0x1",
                logs=logs, logsBloom=BLOOM, to=ADDRESS, contractAddress=None,
                **{"from": SENDER},
            )
            self.transactions[tx_hash] = dict(
                **position, hash=tx_hash, type="0x0", to=ADDRESS, input="0x", nonce=hex(height),
                value="0x0", gas="0x5208", gasPrice="0x1", v="0x1b", r="0x1", s="0x1",
                **{"from": SENDER},
            )
            self.by_block[height] = [tx_hash]

    def block(self, height, full):
        if not 0 <= height <= self.head + self.tip_distance:
            return None
        txs = self.by_block.get(height, [])
        return dict(
            number=hex(height), hash=identity("block", height),
            parentHash=identity("block", height - 1) if height else ZERO,
            sha3Uncles=ZERO, miner=ADDRESS, stateRoot=ZERO, transactionsRoot=ZERO,
            receiptsRoot=ZERO, logsBloom=BLOOM, difficulty="0x0", gasLimit="0x1c9c380",
            gasUsed="0x5208" if txs else "0x0", timestamp=hex(1700000000 + height),
            extraData="0x", mixHash=ZERO, nonce="0x0000000000000000", uncles=[],
            transactions=[self.transactions[tx] for tx in txs] if full else txs,
        )

    def rpc(self, method, params):
        if method == "eth_chainId":
            return hex(CHAIN_ID)
        if method == "eth_blockNumber":
            return hex(self.head + self.tip_distance)
        if method == "eth_getBlockByNumber":
            tag, full = params
            height = self.head + self.tip_distance if tag == "latest" else self.head if tag == "finalized" else int(tag, 16)
            return self.block(height, full)
        if method == "eth_getTransactionReceipt":
            return self.receipts.get(params[0])
        if method == "eth_getBlockReceipts":
            return [self.receipts[tx] for tx in self.by_block.get(int(params[0], 16), [])]
        if method == "eth_getLogs":
            query, = params
            start = int(query.get("fromBlock", "0x0"), 16)
            end = int(query.get("toBlock", hex(self.head)), 16)
            def matches(value, rule):
                return rule is None or value in (rule if isinstance(rule, list) else [rule])
            return [
                log for height, txs in self.by_block.items() if start <= height <= end
                for tx in txs for log in self.receipts[tx]["logs"]
                if matches(log["blockHash"], query.get("blockHash"))
                and matches(log["address"], query.get("address"))
                and all(i < len(log["topics"]) and matches(log["topics"][i], rule)
                        for i, rule in enumerate(query.get("topics", [])))
            ]
        raise ValueError(f"unsupported replay RPC method {method}")

    def expected_rows(self):
        rows = []
        for height in range(self.head, 0, -1):
            block = self.block(height, True)
            for tx in reversed(block["transactions"]):
                receipt = self.receipts[tx["hash"]]
                if receipt["blockHash"] != block["hash"]:
                    raise ValueError("receipt is from another branch")
                for log in reversed(receipt["logs"]):
                    if log["address"] == ADDRESS and log["topics"][0] == TRANSFER:
                        rows.append(dict(kind="event", block_number=height, tx_hash=tx["hash"],
                                         log_index=int(log["logIndex"], 16), params={
                                             "from": "0x" + log["topics"][1][-40:],
                                             "to": "0x" + log["topics"][2][-40:],
                                             "value": str(int(log["data"], 16)),
                                         }))
        return rows

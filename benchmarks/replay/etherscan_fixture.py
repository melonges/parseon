"""Local Etherscan V2 and JSON-RPC views of one deterministic finalized history."""

from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from urllib.parse import parse_qsl, urlsplit

from address_fixture import APPROVAL, SINGLE, words
from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, TRANSFER, Corpus, identity


OTHER = "0x" + "44" * 20
KEY = "replay-only-key"


class History(Corpus):
    def __init__(self, heights, stride, latency):
        super().__init__(heights, 1)
        self.head = heights + 256
        self.latency = latency
        self.feeds = {"getLogs": [], "txlist": [], "tokentx": [], "tokennfttx": [], "token1155tx": []}
        for height, hashes in self.by_block.items():
            base, = hashes
            tx = self.transactions[base]
            receipt = self.receipts[base]
            template = receipt["logs"][0]
            tx.update(to=OTHER)
            receipt.update(to=OTHER, logs=[])

            def add(name, sender, to, logs, *, reverted=False, claim=False):
                position = len(hashes)
                key = identity(name, height)
                first = sum(len(self.receipts[h]["logs"]) for h in hashes)
                fields = {"from": sender, "to": to, "transactionIndex": hex(position)}
                entries = []
                row = dict(hash=key, transactionIndex=str(position), blockNumber=str(height),
                           blockHash=tx["blockHash"], confirmations=str(self.head - height))
                self.feeds["txlist"].append(dict(row, **{"from": sender, "to": to},
                                                 contractAddress="", isError=str(int(reverted))))
                for index, (emitter, topics, data, feed) in enumerate(logs, first):
                    log = dict(template, transactionIndex=hex(position), transactionHash=key,
                               logIndex=hex(index), address=emitter, topics=topics, data=data)
                    entries.append(log)
                    self.feeds["getLogs"].append(log)
                    if feed:
                        self.feeds[feed].append(dict(row, **{"from": SENDER, "to": RECIPIENT},
                                                     contractAddress=emitter))
                hashes.append(key)
                self.transactions[key] = dict(tx, **fields, hash=key, input="0x4e71d92d" if claim else "0x",
                                              value=hex(height) if reverted else "0x0")
                self.receipts[key] = dict(receipt, **fields, transactionHash=key, logs=entries,
                                           cumulativeGasUsed=hex(len(hashes) * 21000),
                                           status="0x0" if reverted else "0x1")

            participants = [words(SENDER), words(RECIPIENT)]
            if height % stride == 0:
                transfer = (ADDRESS, [TRANSFER, *participants], words(height), "tokentx")
                add("claim", SENDER, ADDRESS, [transfer, transfer], claim=True)
            if (height - 1) % stride == 0:
                add("approval", SENDER, OTHER, [(ADDRESS, [APPROVAL, *participants], words(42), None)])
            if (height - 2) % stride == 0:
                add("arbitrary", SENDER, OTHER, [(RECIPIENT, [], "0x1234", None)])
            if (height - 3) % stride == 0:
                add("reverted", RECIPIENT, ADDRESS, [], claim=True, reverted=True)
            if (height - 4) % stride == 0:
                add("nft", SENDER, OTHER, [(OTHER, [TRANSFER, *participants, words(123)], "0x", "tokennfttx")])
            if (height - 5) % stride == 0:
                add("multi", SENDER, OTHER, [(OTHER, [SINGLE, words(OTHER), *participants],
                                             words(12, 3), "token1155tx")])

    def block(self, height, full):
        block = super().block(height, full)
        if block:
            block["gasUsed"] = hex(len(block["transactions"]) * 21000)
        return block

    def rpc(self, method, params):
        time.sleep(self.latency)
        return super().rpc(method, params)


class Explorer:
    def __init__(self, history, restart_at=None):
        self.history = history
        self.restart_at = restart_at
        self.waiting = threading.Event()
        self.release = threading.Event()
        self.requests = []
        self.errors = []
        self.response_bytes = 0
        self.faults = Counter()

    def query(self, params):
        assert params["apikey"] == KEY and int(params["chainid"]) == CHAIN_ID
        action = params["action"]
        if action == "eth_blockNumber":
            assert params["module"] == "proxy"
            if self.faults["missing_terminal_transaction"]:
                self.faults["lag"] += 1
                return dict(jsonrpc="2.0", id=1, result="0x0")
            return dict(jsonrpc="2.0", id=1, result=hex(self.history.head))
        logs = action == "getLogs"
        assert params["module"] == ("logs" if logs else "account")
        start = int(params["fromblock" if logs else "startblock"])
        end = int(params["toblock" if logs else "endblock"])
        assert 1 <= start <= end <= len(self.history.by_block)
        address = params["address"].lower()
        page, limit = int(params["page"]), int(params["offset"])
        assert page >= 1 and 1 <= limit <= 1000
        rows = self.history.feeds[action]
        if logs:
            assert address == ADDRESS and params["topic0"].lower() == TRANSFER
            assert params["topic1"].lower() == words(SENDER) and params["topic0_1_opr"] == "and"
            rows = [log for log in rows if start <= int(log["blockNumber"], 16) <= end
                    and log["address"] == address and log["topics"][:2] == [TRANSFER, words(SENDER)]]
        else:
            rows = [tx for tx in rows if start <= int(tx["blockNumber"]) <= end
                    and address in (tx["from"], tx["to"])]
            if params["sort"] == "desc":
                rows.reverse()
            else:
                assert params["sort"] == "asc"
        if self.restart_at:
            width = self.restart_at
            if start == width + 1 and not self.release.is_set():
                self.waiting.set()
                assert self.release.wait(20), "restart timed out"
            if logs and start == width + 1 and end == 2 * width:
                self.faults["response_limit"] += 1
                return dict(status="0", message="NOTOK",
                            result="Query Timeout occured. Please select a smaller result dataset")
            if start == 2 * width + 1:
                self.faults["ambiguous_empty"] += 1
                return dict(status="0", message="NOTOK", result=[])
            if start == 3 * width + 1 and rows:
                if logs:
                    self.faults["bad_log_position"] += 1
                    rows[1] = dict(rows[1], logIndex="0x10")
                elif action == "txlist" and params["sort"] == "asc":
                    self.faults["missing_terminal_transaction"] += 1
                    rows.pop()
        result = rows[(page - 1) * limit:page * limit]
        if not result:
            return dict(status="0", message="No records found" if logs else "No transactions found", result=[])
        return dict(status="1", message="OK", result=result)

    @contextmanager
    def serve(self):
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                time.sleep(fixture.history.latency)
                url = urlsplit(self.path)
                params = {name.lower(): value for name, value in parse_qsl(url.query)}
                fixture.requests.append(params)
                try:
                    assert url.path == "/v2/api"
                    raw = json.dumps(fixture.query(params)).encode()
                except (AssertionError, KeyError, ValueError) as error:
                    fixture.errors.append((params, repr(error)))
                    self.send_error(400)
                    return
                fixture.response_bytes += len(raw)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                try:
                    self.wfile.write(raw)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
            thread.start()
            try:
                yield f"http://127.0.0.1:{server.server_port}/v2/api"
            finally:
                self.release.set()
                server.shutdown()
                thread.join()

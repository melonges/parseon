"""Freeze a publisher mid-fetch, fail over across real processes and replay dense calls."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, SENDER, SIGNATURE, Corpus, identity
from run import binary_digest, database, http, replay_server, until, verified_coverage


class FaultCorpus(Corpus):
    def __init__(self):
        super().__init__(40, 1)
        self.head = 16
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()
        for height, txs in self.by_block.items():
            original, = txs
            tx = self.transactions[original]
            receipt = self.receipts[original]
            tx.update(transactionIndex="0x1", input="0x4e71d92d")
            receipt["transactionIndex"] = "0x1"
            for log in receipt["logs"]:
                log["transactionIndex"] = "0x1"
            creation = identity("creation", height)
            failed = identity("reverted", height)
            self.transactions[creation] = dict(tx, hash=creation, to=None, input="0x6000", transactionIndex="0x0")
            self.transactions[failed] = dict(tx, hash=failed, transactionIndex="0x2")
            self.receipts[creation] = dict(receipt, transactionHash=creation, transactionIndex="0x0",
                                           to=None, contractAddress=ADDRESS, logs=[])
            self.receipts[failed] = dict(receipt, transactionHash=failed, transactionIndex="0x2", status="0x0", logs=[])
            txs[:] = [creation, original, failed]

        # A separate event has one malformed candidate and shares its target across both policies.
        topic = "0x11b814b68db1b09e3efaa8be019fad3f104fa3e343a05c231a0771d2faea5b7e"
        receipt = self.receipts[identity("transaction", 3)]
        receipt["logs"].append(dict(receipt["logs"][1], topics=[topic], data="0x01", logIndex="0x2"))

    def rpc(self, method, params):
        if method == "eth_getLogs" and not self.release.is_set():
            self.entered.set()
            self.release.wait(timeout=20)
        return super().rpc(method, params)


def process(stack, binary, storage, source, health_path="/readyz", *, extra_env=None):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    listen = f"127.0.0.1:{sock.getsockname()[1]}"
    sock.close()
    directory = stack.enter_context(tempfile.TemporaryDirectory())
    log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
    env = dict(PATH=os.environ["PATH"], HOME=directory, STORAGE_URL=storage,
               WEBHOOK_URL=source + "/webhook", WEBHOOK_SECRET="replay-secret",
               HTTP_LISTEN=listen, POLL_INTERVAL_MS="100", RUST_LOG="warn")
    if extra_env:
        env.update(extra_env)
    proc = subprocess.Popen([binary], env=env, cwd=directory, stdout=log, stderr=log)
    def stop():
        if proc.poll() is None:
            proc.send_signal(signal.SIGCONT)
            proc.terminate()
            try:
                proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    stack.callback(stop)
    api = "http://" + listen
    def ready():
        if proc.poll() is not None:
            log.seek(0)
            raise RuntimeError(log.read())
        try:
            return http(api + health_path)
        except URLError:
            return False
    until(ready, 30, "management listener")
    return api, proc


def enable(route, enabled):
    request = Request(route, data=json.dumps(dict(enabled=enabled)).encode(), method="PATCH",
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def monitor(api, signature, **options):
    row = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=ADDRESS, signature=signature, start_block=1, **options))
    return f"{api}/monitors/{row['id']}"


def run(binary, adapter):
    corpus = FaultCorpus()
    with ExitStack() as stack:
        storage, _ = stack.enter_context(database(adapter))
        source, _, methods, *_ = stack.enter_context(replay_server(corpus, False))
        active, publisher = process(stack, binary, storage, source)
        http(active + "/chains", dict(rpc_url=source))
        event = monitor(active, SIGNATURE)
        until(lambda: http(event)["cursor"] == 16, 20, "initial publication")
        corpus.release.clear()
        corpus.head = 17
        assert corpus.entered.wait(5)
        paused = enable(event, False)
        corpus.release.set()
        time.sleep(0.35)
        assert http(event)["cursor"] == paused["cursor"] == 16
        enable(event, True)
        until(lambda: http(event)["cursor"] == 17, 10, "resumed monitor")

        corpus.entered.clear()
        corpus.release.clear()
        corpus.head = 18
        assert corpus.entered.wait(5)
        publisher.send_signal(signal.SIGSTOP)
        stopped = time.monotonic()
        corpus.release.set()
        standby, _ = process(stack, binary, storage, source)
        other = event.replace(active, standby)
        corpus.head = 32
        until(lambda: http(other)["cursor"] == 32, 155, "standby taking over expired writer lease")
        failover_seconds = time.monotonic() - stopped
        publisher.send_signal(signal.SIGCONT)
        corpus.head = 40
        until(lambda: http(other)["cursor"] == 40, 12, "publication after old writer returns")
        spans = verified_coverage(other, 40)
        events = http(event + "/results?limit=200")["results"]
        expected = corpus.expected_rows()
        assert len(events) == len(expected) == 40
        for row, oracle in zip(events, expected):
            assert all(row[k] == v for k, v in oracle.items()) and row["transaction_index"] == 1

        calls = monitor(standby, "function claim()", end_block=40)
        until(lambda: http(calls)["completed"], 25, "dense call replay")
        rows = http(calls + "/results?limit=200")["results"]
        assert len(rows) == 40
        for height, row in zip(range(40, 0, -1), rows):
            tx = corpus.block(height, True)["transactions"][1]
            assert corpus.receipts[tx["hash"]]["status"] == "0x1"
            assert row["tx_hash"] == tx["hash"] and row["block_hash"] == tx["blockHash"]
            assert row["transaction_index"] == int(tx["transactionIndex"], 16) and row["from"] == SENDER
            assert row["params"] == {} and row["block_number"] == height

        strict = monitor(standby, "event Signed(int256 amount)", end_block=40)
        quarantine = monitor(standby, "event Signed(int256 amount)", end_block=40, decode_policy="quarantine")
        until(lambda: http(quarantine)["completed"], 20, "quarantine publication")
        assert (http(strict)["cursor"] or 0) < 3
        exceptions = http(quarantine + "/exceptions?replay=true")
        ex, = exceptions["items"]
        assert exceptions["unresolved_count"] == 1 and ex["raw"]["data"] == "0x01"
        assert ex["block_number"] == 3 and ex["block_hash"] == identity("block", 3)
        assert ex["transaction_hash"] == identity("transaction", 3) and ex["transaction_index"] == 1
        assert "error" in ex["replay"] and not http(quarantine + "/results")["results"]
        digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return dict(storage=adapter, binary_sha256=binary_digest(binary), failover_seconds=round(failover_seconds, 3), event_rows=len(events),
                    call_rows=len(rows), call_digest=digest, coverage_spans=len(spans), exceptions=1,
                    rpc_methods=dict(methods))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve(strict=True), args.storage), sort_keys=True))

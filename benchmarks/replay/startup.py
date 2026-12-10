"""Restart two registered chains while one RPC blocks, fails a probe, and recovers."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import threading
import time

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, ZERO, Corpus, identity
from failover import process
from run import database, http, replay_server, until


class RestartChain(Corpus):
    def __init__(self, chain_id, heights):
        super().__init__(heights, 1)
        self.chain_id = chain_id
        self.offline = threading.Event()
        self.probing = threading.Event()
        self.fail_probe = threading.Event()
        self.failed_probes = 0
        self.lock = threading.Lock()
        for tx in self.transactions.values():
            height = int(tx["blockNumber"], 16)
            block_hash = self.block_hash(height)
            tx["blockHash"] = block_hash
            receipt = self.receipts[tx["hash"]]
            receipt["blockHash"] = block_hash
            for log in receipt["logs"]:
                log.update(blockHash=block_hash, data=f"0x{height + chain_id:064x}")

    def block_hash(self, height):
        return identity(f"restart-{self.chain_id}", height)

    def block(self, height, full):
        block = super().block(height, full)
        if block is not None:
            block.update(hash=self.block_hash(height),
                         parentHash=self.block_hash(height - 1) if height else ZERO)
        return block

    def rpc(self, method, params):
        if self.offline.is_set():
            self.probing.set()
            self.fail_probe.wait(timeout=12)
            with self.lock:
                self.failed_probes += 1
            raise ValueError("fixture endpoint unavailable")
        if method == "eth_chainId":
            return hex(self.chain_id)
        return super().rpc(method, params)


def verify(api, monitor_id, chain):
    route = f"{api}/monitors/{monitor_id}"
    row = http(route)
    assert row["chain_id"] == chain.chain_id and row["cursor_hash"] == chain.block_hash(chain.head)
    page = http(route + "/results?limit=200")
    assert page["chain_id"] == chain.chain_id and page["watermark"]["hash"] == row["cursor_hash"]
    expected = chain.expected_rows()
    assert len(page["results"]) == len(expected) == chain.head
    for actual, wanted in zip(page["results"], expected):
        for key in wanted:
            assert actual[key] == wanted[key]
        assert actual["block_hash"] == chain.block_hash(actual["block_number"])
    through = 0
    for span in http(route + "/coverage?limit=200"):
        assert span["from_block"] == through + 1
        through = span["through_block"]
        assert span["block_hash"] == chain.block_hash(through)
    assert through == chain.head
    rows = json.dumps(page["results"], sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(rows).hexdigest()


def measure(binary, storage):
    healthy = RestartChain(CHAIN_ID, 12)
    interrupted = RestartChain(CHAIN_ID + 1, 12)
    healthy.head = interrupted.head = 4
    with ExitStack() as stack:
        url, _ = stack.enter_context(database(storage))
        sources = [stack.enter_context(replay_server(chain, False))[0]
                   for chain in (healthy, interrupted)]
        api, original = process(stack, binary, url, sources[0])
        monitors = []
        for chain, endpoint in zip((healthy, interrupted), sources):
            registered = http(api + "/chains", dict(rpc_url=endpoint))
            assert registered["chain_id"] == chain.chain_id
            row = http(api + "/monitors", dict(chain_id=chain.chain_id, address=ADDRESS,
                                                signature=SIGNATURE, start_block=1))
            monitor_id = row["id"]
            until(lambda: http(f"{api}/monitors/{monitor_id}")["cursor"] == 4, 15, "initial publication")
            verify(api, monitor_id, chain)
            monitors.append(monitor_id)
        original.terminate()
        assert original.wait(timeout=15) == 0
        interrupted.offline.set()
        healthy.head = interrupted.head = 12

        started = time.monotonic()
        api, restarted = process(stack, binary, url, sources[0])
        ready_seconds = time.monotonic() - started
        assert http(api + "/readyz")["status"] == "ok"
        assert interrupted.probing.wait(timeout=5)
        route = f"{api}/monitors/{monitors[0]}"
        until(lambda: http(route)["cursor"] == healthy.head, 8, "healthy publication during blocked startup")
        healthy_seconds = time.monotonic() - started
        healthy_digest = verify(api, monitors[0], healthy)
        bad_route = f"{api}/monitors/{monitors[1]}"
        assert http(bad_route)["cursor"] == 4 and interrupted.failed_probes == 0
        blocked = http(f"{api}/chains/{interrupted.chain_id}/health")["worker_state"]
        assert blocked == "starting"

        interrupted.fail_probe.set()
        bad_health = f"{api}/chains/{interrupted.chain_id}/health"
        until(lambda: http(bad_health)["worker_state"] == "degraded", 15, "failed probe recorded")
        failed_while_ready = http(api + "/readyz")["status"] == "ok"
        assert failed_while_ready and interrupted.failed_probes >= 1
        restored = time.monotonic()
        interrupted.offline.clear()
        until(lambda: http(bad_route)["cursor"] == interrupted.head, 30, "automatic retry and publication")
        recovery_seconds = time.monotonic() - restored
        recovered_digest = verify(api, monitors[1], interrupted)
        assert restarted.poll() is None
        assert http(bad_health)["worker_state"] == "running"
        assert verify(api, monitors[0], healthy) == healthy_digest
        return dict(storage=storage, binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    initial_cursor=4, final_cursor=12, healthy_rows=12, recovered_rows=12,
                    healthy_chain=healthy.chain_id, recovered_chain=interrupted.chain_id,
                    healthy_genesis=healthy.block_hash(0), recovered_genesis=interrupted.block_hash(0),
                    healthy_digest=healthy_digest, recovered_digest=recovered_digest,
                    readiness_seconds=round(ready_seconds, 4), healthy_publication_seconds=round(healthy_seconds, 4),
                    failed_probes=interrupted.failed_probes, ready_while_degraded=failed_while_ready,
                    recovery_seconds=round(recovery_seconds, 4))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    options = parser.parse_args()
    print(json.dumps(measure(options.binary.resolve(strict=True), options.storage), sort_keys=True))

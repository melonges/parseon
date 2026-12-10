"""Measure finalized publication lag while a second monitor's historical RPC is blocked."""

import argparse
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import signal
import socket
import statistics
import subprocess
import tempfile
import threading
import time
from urllib.error import URLError

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, Corpus, identity
from run import binary_digest, database, http, replay_server, until


class MixedCorpus(Corpus):
    def __init__(self, blocks):
        super().__init__(512 + blocks, 1)
        self.head = 512
        self.blocked = threading.Event()
        self.release = threading.Event()

    def rpc(self, method, params):
        if method == "eth_getLogs" and int(params[0].get("fromBlock", "0xffff"), 16) < 128:
            self.blocked.set()
            if not self.release.wait(timeout=15):
                raise ValueError("unavailable historical range")
        return super().rpc(method, params)


def run(binary, adapter, samples, poll_ms):
    corpus = MixedCorpus(samples)
    with ExitStack() as stack:
        storage, _ = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            listen = f"127.0.0.1:{sock.getsockname()[1]}"
        api = f"http://{listen}"
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
        env = {**{k: os.environ[k] for k in ("PATH", "HOME") if k in os.environ},
               "STORAGE_URL": storage, "WEBHOOK_URL": source + "/webhook",
               "WEBHOOK_SECRET": "replay-secret", "HTTP_LISTEN": listen,
               "POLL_INTERVAL_MS": str(poll_ms)}
        proc = subprocess.Popen([binary], env=env, cwd=directory, stdout=log, stderr=log)
        def stop():
            corpus.release.set()
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        stack.callback(stop)

        def healthy():
            if proc.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read())
            try:
                return http(api + "/healthz")
            except URLError:
                return False
        until(healthy, 60, "management listener")
        http(api + "/chains", {"rpc_url": source})
        def add(start, end):
            monitor = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=ADDRESS,
                           signature=SIGNATURE, start_block=start, end_block=end))
            return api + f"/monitors/{monitor['id']}"
        live = add(corpus.head, None)
        until(lambda: http(live)["cursor"] == corpus.head, 10, "initial live cursor")
        history = add(1, 128)
        if not corpus.blocked.wait(5):
            raise RuntimeError("historical query never started")
        lags = []
        for _ in range(samples):
            corpus.head += 1
            start = time.monotonic_ns()
            while http(live)["cursor"] != corpus.head:
                if time.monotonic_ns() - start > 10_000_000_000:
                    raise RuntimeError("live monitor stalled")
                time.sleep(0.002)
            lags.append(round((time.monotonic_ns() - start) / 1e6, 3))
            page = http(live + "/results?limit=1")
            if page["results"][0]["block_hash"] != identity("block", corpus.head):
                raise AssertionError("cursor advanced without matching finalized output")
        if http(history)["cursor"] is not None:
            raise AssertionError("cursor crossed unavailable history")
        restored = time.monotonic_ns()
        corpus.release.set()
        until(lambda: http(history)["completed"], 60, "stable historical catch-up")
        catchup_ms = round((time.monotonic_ns() - restored) / 1e6, 3)
        latest = http(history + "/results?limit=1")["results"][0]
        if latest["block_hash"] != identity("block", 128):
            raise AssertionError("restored history published the wrong final block")
        peak_rss = None
        status = Path(f"/proc/{proc.pid}/status")
        if status.exists():
            peak_rss = int(next(line.split()[1] for line in status.read_text().splitlines()
                                if line.startswith("VmHWM:")))
        ordered = sorted(lags)
        p95 = ordered[math.ceil(samples * 0.95) - 1]
        print(json.dumps(dict(storage=adapter, binary_sha256=binary_digest(binary), poll_ms=poll_ms, samples=samples, lag_ms=lags,
                    median_ms=statistics.median(lags), p95_ms=p95,
                    p99_ms=ordered[math.ceil(samples * 0.99) - 1],
                    history_catchup_ms=catchup_ms, peak_rss_kib=peak_rss), indent=2))
        if p95 > 2 * poll_ms:
            raise AssertionError("p95 publication lag exceeded two poll intervals")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], default="postgres")
    parser.add_argument("--samples", type=int, default=25)
    parser.add_argument("--poll-ms", type=int, default=100)
    args = parser.parse_args()
    if args.samples < 1 or args.poll_ms < 1:
        parser.error("samples and poll interval must be positive")
    run(args.binary.resolve(strict=True), args.storage, args.samples, args.poll_ms)

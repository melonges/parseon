"""Publish 10 matches/s during an outage and measure ordered catch-up at 50 acknowledgements/s."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import threading
import time

from corpus import SIGNATURE, Corpus
from failover import monitor, process
from run import database, http, replay_server, until


class LiveCorpus(Corpus):
    def __init__(self, total):
        super().__init__(total, 1)
        self.total = total
        self.started = None
        self.head = 0
        self.head_lock = threading.Lock()

    def live_height(self):
        return min(self.total, int((time.monotonic() - self.started) * 10))

    def rpc(self, method, params):
        with self.head_lock:
            if self.started is not None:
                self.head = self.live_height()
        return super().rpc(method, params)

    def finish_ingress(self):
        with self.head_lock:
            self.total = self.live_height()


def measure(binary, adapter, outage, drain):
    executable_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
    corpus = LiveCorpus((outage + drain) * 10)
    effects = {}
    seen_ids = set()
    duplicates = 0
    last_ack = 0
    receiver_lock = threading.Lock()
    failure = None

    def receiver(batch):
        nonlocal duplicates, last_ack, failure
        with receiver_lock:
            if time.monotonic() < corpus.started + outage:
                return 503
            time.sleep(max(0, last_ack + 0.02 - time.monotonic()))
            last_ack = time.monotonic()
            seq = batch["sequence"]
            if seq in effects:
                if effects[seq] != batch:
                    failure = "retry changed payload"
                duplicates += 1
            elif seq != len(effects) + 1 or seq != batch["block_number"] or batch["delivery_id"] in seen_ids:
                failure = "subscription sequence, block or delivery ID mismatch"
            else:
                seen_ids.add(batch["delivery_id"])
                effects[seq] = batch
                if seq == 1:
                    return 0
            return 500 if failure else 204

    def caught_up():
        if failure:
            raise AssertionError(failure)
        return duplicates and len(effects) >= corpus.live_height() - 2

    with ExitStack() as stack:
        storage, _ = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False, receiver))
        api, _ = process(stack, binary, storage, source)
        http(api + "/chains", {"rpc_url": source})
        route = monitor(api, SIGNATURE)
        corpus.started = time.monotonic()
        deadline = corpus.started + outage + drain
        time.sleep(outage)
        at_recovery = http(route)["cursor"] or 0
        until(caught_up, deadline - time.monotonic(), "outbox drain deadline")
        seconds = time.monotonic() - corpus.started - outage
        if at_recovery < outage * 10 - 10 or len(effects) < outage * 10:
            raise AssertionError("source stopped publishing during outage")

        corpus.finish_ingress()
        until(lambda: http(route)["cursor"] == corpus.total
              and http(api + "/deliveries")["pending_deliveries"] == 0,
              deadline - time.monotonic(), "final durable acknowledgement")
        durable_seconds = time.monotonic() - corpus.started - outage
        if durable_seconds > drain:
            raise TimeoutError("final durable acknowledgement exceeded the drain deadline")
        if failure or len(effects) != corpus.total:
            raise AssertionError(failure or "published range differs from consumer effects")
        return dict(storage=adapter, binary_sha256=executable_hash,
                    outage_seconds=outage, committed_at_recovery=at_recovery,
                    drain_seconds=round(seconds, 3), durable_drain_seconds=round(durable_seconds, 3), final_pending=0,
                    unique_deliveries=len(effects), duplicate_attempts=duplicates)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--outage-seconds", type=int, default=1800)
    parser.add_argument("--drain-seconds", type=int, default=600)
    args = parser.parse_args()
    print(json.dumps(measure(args.binary.resolve(strict=True), args.storage, args.outage_seconds, args.drain_seconds),
                     sort_keys=True))

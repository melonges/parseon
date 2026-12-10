"""Kill Parseon after the receiver writes its HTTP success and before Parseon can record it."""

import argparse
from contextlib import ExitStack, closing
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import threading
import time

from corpus import SIGNATURE, Corpus, identity
from failover import monitor, process
from run import database, http, replay_server, until


def measure(binary, adapter):
    head = 4
    corpus = Corpus(head, 1)
    persisted = threading.Event()
    allow_success = threading.Event()
    success_sent = threading.Event()
    attempts = []
    with ExitStack() as stack:
        db_file = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "consumer.sqlite"
        with closing(sqlite3.connect(db_file)) as db:
            db.execute("CREATE TABLE effects(sequence INTEGER PRIMARY KEY, id TEXT UNIQUE, envelope TEXT)")
            db.commit()

        def receive(payload):
            seq = payload["sequence"]
            delivery_id = payload["delivery_id"]
            encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            with closing(sqlite3.connect(db_file)) as db:
                with db:
                    old = db.execute("SELECT id, envelope FROM effects WHERE sequence=?", (seq,)).fetchone()
                    if old is None:
                        db.execute("INSERT INTO effects VALUES(?, ?, ?)", (seq, delivery_id, encoded))
                    elif old != (delivery_id, encoded):
                        raise AssertionError("a redelivery changed its ID or payload")
            attempts.append(seq)
            if len(attempts) == 1:
                persisted.set()
                if not allow_success.wait(timeout=8):
                    raise TimeoutError("publisher did not reach its crash boundary")
            return 204

        def after_response(payload, status):
            if payload["sequence"] == 1 and status == 204:
                success_sent.set()

        storage, _ = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False, receive, after_response))
        api, publisher = process(stack, binary, storage, source)
        http(api + "/chains", {"rpc_url": source})
        route = monitor(api, SIGNATURE, end_block=head)
        until(lambda: http(route)["completed"], 8, "all webhook batches durably enqueued")
        if not persisted.wait(timeout=8):
            raise TimeoutError("receiver did not persist its first effect")
        assert http(api + "/deliveries")["pending_deliveries"] == head

        publisher.send_signal(signal.SIGSTOP)
        _, stopped = os.waitpid(publisher.pid, os.WUNTRACED)
        assert os.WIFSTOPPED(stopped)
        allow_success.set()
        if not success_sent.wait(timeout=3):
            raise TimeoutError("receiver did not write the successful response")
        publisher.kill()
        assert publisher.wait(timeout=5) == -signal.SIGKILL

        started = time.monotonic()
        api, _ = process(stack, binary, storage, source)
        until(lambda: http(api + "/deliveries")["pending_deliveries"] == 0,
              90, "recovery of the outstanding delivery lease")
        assert attempts == [1, *range(1, head + 1)], attempts
        with closing(sqlite3.connect(db_file)) as db:
            effects = db.execute("SELECT envelope FROM effects ORDER BY sequence").fetchall()
        assert len(effects) == head
        for expected_seq, (envelope,) in enumerate(effects, start=1):
            item = json.loads(envelope)
            assert item["sequence"] == item["block_number"] == expected_seq
            assert item["block_hash"] == identity("block", expected_seq)
        return dict(storage=adapter, binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    pending_at_crash=head, receiver_status_before_crash=204,
                    attempted_sequences=attempts, durable_receiver_effects=len(effects),
                    final_pending=0, restart_to_drain_seconds=round(time.monotonic()-started, 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    args = parser.parse_args()
    print(json.dumps(measure(args.binary.resolve(strict=True), args.storage), sort_keys=True))

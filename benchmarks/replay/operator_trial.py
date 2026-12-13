"""Run a private live monitor and a recoverable historical webhook for an operator trial."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import shlex
import tempfile
import threading
import time

from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, SIGNATURE, Corpus, identity
from failover import process
from run import database, http, replay_server, until


HISTORY_END = 32
LIVE_START = 64
LAST_HEIGHT = LIVE_START + 3600


class LiveChain(Corpus):
    def __init__(self):
        super().__init__(LAST_HEIGHT, 1)
        self.head = LIVE_START
        self.started = None
        self.lock = threading.Lock()

    def rpc(self, method, params):
        with self.lock:
            if self.started is not None:
                self.head = min(LAST_HEIGHT, LIVE_START + int(time.monotonic() - self.started))
            return super().rpc(method, params)


class Receiver:
    def __init__(self, directory):
        self.directory = directory
        self.seen = {}
        self.lock = threading.Lock()
        self.log = directory / "receiver.jsonl"
        self.log.touch()

    def __call__(self, payload):
        height = payload.get("block_number")
        key = payload.get("delivery_id")
        if type(height) is not int or not isinstance(key, str) or not key:
            return 400
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        operation = payload.get("operation", "apply")
        rows = payload.get("results")
        expected = {"from": SENDER, "to": RECIPIENT, "value": str(height)}
        valid_range = 1 <= height <= HISTORY_END or LIVE_START <= height <= LAST_HEIGHT
        valid = (valid_range and payload.get("block_hash") == identity("block", height)
                 and isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict)
                 and rows[0].get("tx_hash") == identity("transaction", height)
                 and rows[0].get("log_index") == 1 and rows[0].get("params") == expected)
        if operation == "revision_changed":
            valid = (payload.get("version") == 2 and height == HISTORY_END
                     and payload.get("block_hash") == identity("block", height)
                     and type(payload.get("previous_revision_id")) is int
                     and type(payload.get("revision_id")) is int
                     and payload["previous_revision_id"] != payload["revision_id"])
        elif operation != "apply":
            valid = False
        with self.lock:
            status = 204
            if not valid or (key in self.seen and self.seen[key] != digest):
                status = 409
            elif height <= HISTORY_END and not (self.directory / "receiver-fixed").exists():
                status = 422
            duplicate = key in self.seen
            if status == 204:
                self.seen[key] = digest
            attempt = dict(time=time.time(), block=height, delivery_id=key, payload_sha256=digest,
                           operation=operation, status=status,
                           effect=status == 204 and not duplicate and operation == "apply",
                           duplicate=duplicate)
            with self.log.open("a") as out:
                out.write(json.dumps(attempt, separators=(",", ":")) + "\n")
            return status


def check(directory):
    with (directory / "receiver.jsonl").open() as source:
        attempts = [json.loads(line) for line in source if line.endswith("\n")]
    effects = [item for item in attempts if item["effect"]]
    history = [item for item in effects if item["block"] <= HISTORY_END]
    live = [item for item in effects if item["block"] >= LIVE_START]
    rejected = [item for item in attempts if item["status"] == 422]
    assert [item["block"] for item in history] == list(range(1, HISTORY_END + 1)), "incomplete or out-of-order historical effects"
    assert live and [item["block"] for item in live] == list(range(LIVE_START, live[-1]["block"] + 1)), "gap or duplicate live effect"
    assert all(item["status"] in (204, 422) for item in attempts), "receiver observed an unexpected payload or identity"
    accepted = {item["delivery_id"]: item["payload_sha256"] for item in effects}
    acknowledged = {item["delivery_id"]: item["payload_sha256"] for item in attempts if item["status"] == 204}
    assert rejected and all(acknowledged.get(item["delivery_id"]) == item["payload_sha256"] for item in rejected), "rejected payload has not been recovered unchanged"
    assert len(accepted) == len(effects)
    assert any(item["time"] > rejected[0]["time"] and item["time"] < history[-1]["time"] for item in live), "no live publication observed during recovery"
    return dict(historical_effects=len(history), live_effects=len(live), last_live_height=live[-1]["block"],
                rejected_attempts=len(rejected), duplicate_attempts=sum(a["duplicate"] for a in attempts),
                longest_live_delivery_gap_seconds=round(max((b["time"]-a["time"] for a,b in zip(live,live[1:])), default=0), 3))


def run(binary, storage):
    with ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="parseon-operator-")))
        chain = LiveChain()
        receiver = Receiver(directory)
        url, _ = stack.enter_context(database(storage))
        source, *_ = stack.enter_context(replay_server(chain, False, receiver))
        target = dict(chain_id=CHAIN_ID, address=ADDRESS, signature=SIGNATURE)
        history = dict(version=1, name="historical-transfers", monitor=dict(target, start_block=1, end_block=HISTORY_END))
        revised = dict(history, monitor=dict(history["monitor"], filter={"field":"params.value","op":"gt","value":"16"}))
        for filename, definition in (("original.json", history), ("revised.json", revised)):
            (directory / filename).write_text(json.dumps(definition, indent=2) + "\n")
        env = dict(TRIAL_DIR=directory, RPC_URL=source, WEBHOOK_URL=source + "/webhook", STORAGE_URL=url)
        if binary:
            api, server = process(stack, binary, url, source)
            http(api + "/chains", dict(rpc_url=source))
            row = http(api + "/monitors", dict(target, start_block=LIVE_START))
            until(lambda: receiver.log.stat().st_size or server.poll() is not None, 12, "first live callback on webhook build")
            assert server.poll() is None
            env.update(PARSEON_BIN=binary, PARSEON_API_URL=api, LIVE_ID=row["id"])
        chain.started = time.monotonic()
        env_file = directory / "trial.env"
        env_file.write_text("".join(f"export {name}={shlex.quote(str(value))}\n" for name,value in env.items()))
        print(f"source {shlex.quote(str(env_file))}", flush=True)
        try:
            while not (directory / "stop").exists() and time.monotonic() - chain.started < LAST_HEIGHT - LIVE_START:
                time.sleep(0.25)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--binary", type=Path, help="Parseon executable built with webhook-sink")
    mode.add_argument("--incumbent", action="store_true", help="Expose the same RPC, receiver and empty database")
    mode.add_argument("--check", type=Path, metavar="TRIAL_DIR", help="Verify receiver effects before ending the exercise")
    p.add_argument("--storage", choices=["postgres", "mongodb"], default="postgres")
    args = p.parse_args()
    if args.check:
        print(json.dumps(check(args.check), sort_keys=True))
    else:
        run(args.binary.resolve(strict=True) if args.binary else None, args.storage)

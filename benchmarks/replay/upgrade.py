"""Generate v0.8 results, upgrade the same database, and verify a finalized shadow rebuild."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import signal
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, SIGNATURE, identity
from failover import FaultCorpus, monitor, process
from run import binary_digest, database, http, replay_server, until


CALL = "function transfer(address to,uint256 amount)"
HEIGHT = 16


class UpgradeCorpus(FaultCorpus):
    def __init__(self):
        super().__init__()
        self.fork_height = None
        for height, txs in self.by_block.items():
            for tx_hash in txs[1:]:
                self.transactions[tx_hash]["input"] = "0xa9059cbb" + RECIPIENT[2:].zfill(64) + f"{height:064x}"

    def block(self, height, full):
        block = super().block(height, full)
        if block and height == self.fork_height:
            block["hash"] = identity("fork", height)
        return block


def patch(path, fields):
    request = Request(path, data=json.dumps(fields).encode(), method="PATCH",
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=12) as response:
        return json.load(response)


def stop(server):
    server.send_signal(signal.SIGINT)
    server.wait(timeout=35)
    assert server.returncode == 0


def original_rows(api, number):
    return http(f"{api}/monitors/{number}/revisions/{number}/results?limit=200")["results"]


def digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def comparable_digest(export):
    hasher = hashlib.sha256()
    for row in export:
        normalized = dict(row, block_hash=None, transaction_index=None)
        normalized["from" if row["kind"] == "call" else "emitter"] = None
        encoded = json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode()
        hasher.update(len(encoded).to_bytes(8, "big"))
        hasher.update(encoded)
    return "0x" + hasher.hexdigest()


def check_legacy(export, migrated):
    assert len(export) == len(migrated) == HEIGHT
    for old, new in zip(export, migrated):
        assert old == {key: new[key] for key in old}
        for field in ("block_hash", "generation", "transaction_index", "emitter" if old["kind"] == "event" else "from"):
            assert field in new and new[field] is None, (field, new)


def rebuild(api, number, overlapping, kind):
    route = f"{api}/monitors/{number}"
    shadow = http(route + "/rebuild", {})["id"]
    assert shadow != number and http(route + "/rebuild", {})["id"] == shadow
    until(lambda: http(f"{api}/monitors/{shadow}")["completed"], 30, "replay of old monitor")
    comparison = route + f"/revisions/{shadow}"
    check = http(comparison + "/compare", {})
    assert check["matches"] and check["exceptions_match"]
    assert check["original_rows"] == check["shadow_rows"] == HEIGHT
    assert check["original_digest"] == check["shadow_digest"] == comparable_digest(overlapping)
    assert http(route + "/results")["revision_id"] == number
    assert http(comparison + "/publish", {})["published"]
    page = http(route + "/results?limit=200")
    assert page["revision_id"] == shadow and page["watermark"]["hash"] == identity("block", HEIGHT)
    for height, row, old in zip(range(HEIGHT, 0, -1), page["results"], overlapping, strict=True):
        assert {k: row[k] for k in old} == old
        assert row["transaction_index"] == 1 and row["generation"] is not None
        assert row["block_hash"] == identity("block", height)
        assert row["tx_hash"] == identity("transaction", height)
        if kind == "call":
            assert row["from"] == SENDER and row["params"] == {"to": RECIPIENT, "amount": str(height)}
        else:
            assert row["emitter"] == ADDRESS and row["log_index"] == 1
    check_legacy(overlapping, original_rows(api, number))
    return shadow, check["original_digest"]


def refuse_divergent_rebuild(api, number, exported):
    route = f"{api}/monitors/{number}"
    shadow = http(route + "/rebuild", {})["id"]
    until(lambda: http(f"{api}/monitors/{shadow}")["completed"], 30, "replay of divergent export")
    comparison = route + f"/revisions/{shadow}"
    check = http(comparison + "/compare", {})
    assert check["original_rows"] == check["shadow_rows"] == HEIGHT
    assert not check["matches"] and check["original_digest"] != check["shadow_digest"]
    post = Request(comparison + "/publish", data=b"{}", headers={"Content-Type": "application/json"})
    try:
        with urlopen(post, timeout=12) as response:
            raise AssertionError(f"published divergent export: {response.read()}")
    except HTTPError as error:
        assert error.code == 409
    assert http(route + "/results")["revision_id"] == number
    check_legacy(exported, original_rows(api, number))


def run(old, new, adapter):
    corpus = UpgradeCorpus()
    with ExitStack() as stack:
        storage, _ = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False))
        api, legacy = process(stack, old, storage, source, health_path="/healthz")
        http(api + "/chains", {"rpc_url": source})
        stop(legacy)
        api, legacy = process(stack, old, storage, source, health_path="/healthz")
        exports = {}
        for kind, abi in [("event", SIGNATURE), ("call", CALL)]:
            route = monitor(api, abi, end_block=HEIGHT)
            until(lambda: http(route)["completed"], 30, "v0.8 publication")
            rows = http(route + "/results?limit=200")
            assert len(rows) == HEIGHT and all(row["kind"] == kind for row in rows)
            exports[kind] = int(route.rsplit("/", 1)[1]), rows
        raw_log = corpus.receipts[identity("transaction", 4)]["logs"][0]
        previous = raw_log["data"]
        raw_log["data"] = f"0x{1004:064x}"
        divergent_monitor = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=RECIPIENT,
                                signature=SIGNATURE, start_block=1, end_block=HEIGHT))
        divergent = f"{api}/monitors/{divergent_monitor['id']}"
        until(lambda: http(divergent)["completed"], 30, "divergent historical v0.8 export")
        divergent_rows = http(divergent + "/results?limit=200")
        divergent_id = int(divergent.rsplit("/", 1)[1])
        stop(legacy)
        raw_log["data"] = previous

        api, current = process(stack, new, storage, source)
        chain = f"{api}/chains/{CHAIN_ID}"
        assert http(chain)["anchor"] is None
        for number, rows in exports.values():
            assert http(f"{api}/monitors/{number}")["cursor_hash"] is None
            check_legacy(rows, original_rows(api, number))
        assert patch(chain, {"rpc_url": source})["anchor"]["checkpoint_number"] == HEIGHT
        revisions = {}
        for kind, (number, rows) in exports.items():
            shadow, row_digest = rebuild(api, number, rows, kind)
            revisions[kind] = {"original": number, "shadow": shadow, "rows": len(rows),
                               "export_digest": digest(rows), "comparison_digest": row_digest}
        refuse_divergent_rebuild(api, divergent_id, divergent_rows)
        corpus.head = HEIGHT + 1
        fresh = monitor(api, SIGNATURE, end_block=corpus.head)
        until(lambda: http(fresh)["completed"], 30, "post-upgrade finalized publication")
        stop(current)

        corpus.fork_height = corpus.head
        restored, _ = process(stack, new, storage, source)
        chain = f"{restored}/chains/{CHAIN_ID}"
        until(lambda: not http(chain)["enabled"], 30, "suspension on newest durable hash conflict")
        fault = http(chain)["last_conflict"]
        assert fault["number"] == corpus.head and fault["expected"] == identity("block", corpus.head)
        assert fault["observed"] == identity("fork", corpus.head)
        suspended_metric = f'parseon_chain_suspended{{chain_id="{CHAIN_ID}"}}'
        until(lambda: f"{suspended_metric} 1" in http(restored + "/metrics"), 10,
              "finalized conflict alert")
        try:
            patch(chain, {"enabled": True})
        except HTTPError as error:
            assert error.code == 400
        else:
            raise AssertionError("reactivated a conflicting finalized source")
        assert not http(chain)["enabled"]
        for kind, (number, rows) in exports.items():
            check_legacy(rows, original_rows(restored, number))
            assert http(f"{restored}/monitors/{number}/results")["revision_id"] == revisions[kind]["shadow"]
        corpus.fork_height = None
        healthy = patch(chain, {"enabled": True})
        assert healthy["enabled"] and healthy["last_conflict"] == fault
        until(lambda: f"{suspended_metric} 0" in http(restored + "/metrics"), 10,
              "finalized conflict alert clears after recovery")
        return dict(storage=adapter, old_binary_sha256=binary_digest(old), binary_sha256=binary_digest(new), revisions=revisions, checked_conflict_at=fault["number"], divergent_promotion_refused=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-binary", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.old_binary.resolve(strict=True), args.binary.resolve(strict=True), args.storage), sort_keys=True))

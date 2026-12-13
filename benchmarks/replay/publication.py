"""Publish two verified revisions of an open-ended monitor and resume on its original subscription."""

import argparse
from contextlib import ExitStack, closing
import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, Corpus
from failover import enable, process
from run import binary_digest, database, http, replay_server, until, verified_coverage

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "examples"))
from webhook_receiver import Receiver


def changed_definition(binary, api, logical_id, manifest, frozen_revision, corpus, interrupted=None):
    logical = f"{api}/monitors/{logical_id}"
    rule = {"field": "block.number", "op": "gt", "value": "4"}
    changed = dict(manifest, monitor=dict(manifest["monitor"], filter=rule))
    with tempfile.TemporaryDirectory() as work:
        path = Path(work) / "changed.json"
        path.write_text(json.dumps(changed))
        def rebuild(*args):
            command = [binary, "rebuild", str(logical_id), *args, "--api-url", api]
            return json.loads(subprocess.check_output(command, cwd=work))
        candidate = rebuild("--manifest", path)["id"]
        assert http(logical + "/revisions", changed)["id"] == candidate
        until(lambda: http(f"{api}/monitors/{candidate}")["completed"], 20, "revised manifest backfill")
        command = ("--revision", str(candidate))
        report = rebuild(*command)
        assert not report["matches"] and (report["original_rows"], report["shadow_rows"]) == (12, 8)
        route = f"{logical}/revisions/{candidate}/publish"
        for query in ("", "?accept_comparison=0x" + "0"*64):
            try:
                http(route + query, {})
            except RuntimeError as err:
                assert "409" in str(err), err
            else:
                raise AssertionError("unreviewed differing revision was published")
        outcome = rebuild(*command, "--publish", "--accept-comparison", report["comparison_id"])
        assert outcome["published"] and not outcome["matches"]
        assert http(api + "/manifests/plan", changed)["action"] == "unchanged"
        assert http(api + "/manifests/plan", manifest)["action"] == "conflict"
        active = http(api + "/manifests/apply", changed)
        assert active["id"] == logical_id and active["filter"] == rule
        assert http(logical)["filter"] == rule and not http(logical)["enabled"]
        assert [r["block_number"] for r in http(f"{logical}/revisions/{frozen_revision}/results")["results"]] == list(range(12, 0, -1))
        assert not http(f"{logical}/revisions/{candidate}/compare", {})["matches"]
        if interrupted is not None:
            assert interrupted.wait(20), "receiver did not interrupt the export"
        corpus.head = 14
        enable(logical, True)
        until(lambda: http(logical)["cursor"] == 14, 20, "revised rule resumed")
        page = http(logical + "/results")
        assert page["revision_id"] == candidate and [r["block_number"] for r in page["results"]] == list(range(14, 4, -1))
    return report["comparison_id"]


def run(binary, adapter, webhook):
    corpus = Corpus(14, 1)
    corpus.head = 4
    with ExitStack() as stack:
        receiver_db = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "consumer.sqlite"
        interrupted = threading.Event()
        restarted = threading.Event()
        attempts = []
        receiver = None

        def receive(payload):
            if payload["operation"] == "revision_changed" and payload["block_number"] == 12:
                # Interrupt the export after committing its first page, and allow the
                # publisher to advance the new revision while the receiver is down.
                attempts.append(payload)
                if len(attempts) == 1:
                    assert not receiver.receive(payload, max_pages=1)
                    interrupted.set()
                    return 503
                if not restarted.is_set():
                    return 503
            return 200 if receiver.receive(payload) else 503

        storage, _ = stack.enter_context(database(adapter))
        source, _, _, deliveries, _ = stack.enter_context(
            replay_server(corpus, False, receive if webhook else None)
        )
        api, proc = process(stack, binary, storage, source)
        if webhook:
            receiver = Receiver(receiver_db, api, page_size=2)
        http(api + "/chains", dict(rpc_url=source))
        manifest = {"version":1,"name":"open-ended","monitor":{"chain_id":CHAIN_ID,
                    "address":ADDRESS,"signature":SIGNATURE,"start_block":1}}
        previous = logical_id = http(api + "/manifests/apply",manifest)["id"]
        logical = f"{api}/monitors/{logical_id}"
        generations = []
        for through, end in ((4, 8), (8, 12)):
            until(lambda: http(logical)["cursor"] == through, 20, "original cursor")
            paused = enable(logical, False)
            assert paused["id"] == logical_id and paused["end_block"] is None and not paused["completed"]
            actor = http(logical + "/rebuild", {})["id"]
            until(lambda: http(f"{api}/monitors/{actor}")["completed"], 20, "replayed prefix")
            prior = http(logical + "/results?limit=1")["next_cursor"]
            report = http(f"{logical}/revisions/{actor}/publish", {})
            assert report["published"] and report["matches"] and report["original_rows"] == through
            assert not http(logical)["enabled"] and not http(logical)["completed"]
            try:
                http(logical + "/results?limit=1&cursor=" + prior)
            except RuntimeError as err:
                assert "409" in str(err) and "stale_cursor" in str(err)
            else:
                raise AssertionError("cursor survived the active revision switch")
            corpus.head = end
            if through == 4:
                if webhook:
                    until(lambda: http(api + "/deliveries")["pending_deliveries"] == 0,
                          20, "acknowledging the first revision switch")
                proc.terminate()
                proc.wait(timeout=15)
                api, proc = process(stack, binary, storage, source)
                if webhook:
                    receiver = Receiver(receiver_db, api, page_size=2)
                logical = f"{api}/monitors/{logical_id}"
            resumed = enable(logical, True)
            assert resumed["id"] == logical_id and resumed["enabled"] and resumed["cursor"] == through
            generations.append(resumed["generation"])
            until(lambda: http(logical)["cursor"] == end, 20, "stable monitor publishing new heights")
            page = http(logical + "/results")
            assert page["revision_id"] == actor and page["monitor_id"] == logical_id
            rows = page["results"]
            assert [r["block_number"] for r in rows] == list(range(end, 0, -1))
            assert all(all(row[k] == v for k,v in expected.items()) for row,expected in zip(rows, corpus.expected_rows()))
            assert all(row["generation"] == resumed["generation"] for row in rows if row["block_number"] > through)
            assert http(f"{logical}/revisions/{actor}/publish", {})["matches"]
            assert verified_coverage(logical, end)[-1]["generation"] == resumed["generation"]
            current = http(api + "/manifests/apply", manifest)
            assert current["id"] == logical_id and current["cursor"] == end and current["enabled"]
            assert next(row for row in http(api + "/monitors") if row["id"] == logical_id)["cursor"] == end
            old = http(f"{logical}/revisions/{previous}/results")
            assert [r["block_number"] for r in old["results"]] == list(range(through, 0, -1))
            try:
                enable(f"{api}/monitors/{actor}", True)
            except HTTPError as err:
                assert err.code == 409
            else:
                raise AssertionError("physical revision allowed an independent resume")
            previous = actor
        assert generations[1] > generations[0]
        if webhook:
            until(lambda: len(deliveries) == 14, 20, "ordered live deliveries and revision switches")
            assert [(d["operation"], d["block_number"]) for d in deliveries] == [
                *(("apply", n) for n in range(1, 5)), ("revision_changed", 4),
                *(("apply", n) for n in range(5, 9)), ("revision_changed", 8),
                *(("apply", n) for n in range(9, 13)),
            ]
            assert [d["sequence"] for d in deliveries] == list(range(1, 15))
            assert all(d["monitor_id"] == logical_id for d in deliveries)
            assert len({d["delivery_id"].rsplit("/",1)[0] for d in deliveries}) == 1
        enable(logical, False)
        obsolete = http(logical + "/rebuild", {})["id"]
        until(lambda: http(f"{api}/monitors/{obsolete}")["completed"], 20, "replayed stale revision")
        enable(logical, True)
        enable(logical, False)
        try:
            http(f"{logical}/revisions/{obsolete}/publish", {})
        except RuntimeError as err:
            assert "409" in str(err)
        else:
            raise AssertionError("published a stale source generation")
        assert http(logical+"/results")["revision_id"] == previous
        with urlopen(Request(f"{api}/monitors/{obsolete}", method="DELETE"), timeout=15) as response:
            assert response.status == 204
        impact = http(logical + "/deletion-impact")
        assert impact == {"monitors":3, "result_rows":24}, impact
        comparison = changed_definition(
            binary, api, logical_id, manifest, previous, corpus, interrupted if webhook else None
        )
        if webhook:
            notification = attempts[0]
            assert notification["previous_revision_id"] == previous
            assert notification["revision_id"] == http(logical+"/results")["revision_id"]
            subscription = notification["delivery_id"].rsplit("/", 1)[0]
            with closing(sqlite3.connect(receiver_db)) as db:
                cursor, = db.execute("SELECT cursor FROM exports").fetchone()
                assert cursor
                assert db.execute("SELECT COUNT(*) FROM staged").fetchone() == (2,)
                assert db.execute("SELECT COUNT(*) FROM results").fetchone() == (12,)
                assert db.execute("SELECT sequence FROM subscriptions").fetchone() == (14,)
            pin = f"{logical}/revisions/{notification['revision_id']}/results?publication=true&limit=2"
            resumed_page = http(pin + "&cursor=" + cursor)
            assert resumed_page["watermark"] == {
                "height": 12, "hash": notification["block_hash"],
                "generation": notification["generation"],
            }
            assert [row["block_number"] for row in resumed_page["results"]] == [10, 9]
            receiver = Receiver(receiver_db, api, page_size=2)
            restarted.set()
            until(lambda: len(deliveries) == 17, 20, "sequence after replacement manifest")
            assert [(d["operation"], d["block_number"]) for d in deliveries[-3:]] == [
                ("revision_changed", 12), ("apply", 13), ("apply", 14)
            ]
            assert [d["sequence"] for d in deliveries] == list(range(1, 18))
            assert len(attempts) > 1 and all(item == notification for item in attempts)
            assert receiver.receive(notification)
            with closing(sqlite3.connect(receiver_db)) as db:
                assert db.execute("SELECT COUNT(*) FROM exports").fetchone() == (0,)
                assert db.execute("SELECT COUNT(*) FROM staged").fetchone() == (0,)
                assert db.execute("SELECT sequence FROM subscriptions").fetchone() == (17,)
                stored = db.execute(
                    "SELECT row FROM results WHERE subscription=? ORDER BY block DESC", (subscription,)
                )
                replica = [json.loads(row) for (row,) in stored]
            assert replica == http(logical + "/results")["results"]
            assert [row["block_number"] for row in replica] == list(range(14, 4, -1))
        with urlopen(Request(logical, method="DELETE"), timeout=15) as response:
            assert response.status == 204
        assert http(api + "/monitors") == []
        assert http(f"{api}/chains/{CHAIN_ID}/deletion-impact") == {"monitors":0, "result_rows":0}
        return dict(storage=adapter, binary_sha256=binary_digest(binary), verified_publications=2, stable_monitor_id=logical_id,
                    final_cursor=14, changed_definition_comparison=comparison, resumed_generations=generations, ordered_deliveries=len(deliveries))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres","mongodb"], required=True)
    parser.add_argument("--webhook", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve(strict=True),args.storage,args.webhook),sort_keys=True))

"""Publish two verified revisions of an open-ended monitor and resume on its original subscription."""

import argparse
from contextlib import ExitStack
import json
import subprocess
import tempfile
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, Corpus
from failover import enable, process
from run import binary_digest, database, http, replay_server, until, verified_coverage


def changed_definition(binary, api, logical_id, manifest, frozen_revision, corpus):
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
        storage, _ = stack.enter_context(database(adapter))
        source, _, _, deliveries, _ = stack.enter_context(replay_server(corpus, False))
        api, proc = process(stack, binary, storage, source)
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
                proc.terminate()
                proc.wait(timeout=15)
                api, proc = process(stack, binary, storage, source)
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
            until(lambda: len(deliveries) >= 12, 20, "ordered live deliveries")
            assert [d["block_number"] for d in deliveries] == list(range(1,13))
            assert [d["sequence"] for d in deliveries] == list(range(1,13))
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
        comparison = changed_definition(binary, api, logical_id, manifest, previous, corpus)
        if webhook:
            until(lambda: len(deliveries) == 14, 20, "sequence after replacement manifest")
            assert [d["block_number"] for d in deliveries] == list(range(1,15))
            assert [d["sequence"] for d in deliveries] == list(range(1,15))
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

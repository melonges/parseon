"""Verify progress with a per-subscription webhook byte cap smaller than the backfill."""

import argparse
from collections import defaultdict
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import threading

from corpus import CHAIN_ID, SIGNATURE, Corpus, identity
from failover import enable, monitor, process
from run import database, http, replay_server, until


def measure(binary, adapter, timeout=30):
    head = 12
    limit = 1000
    corpus = Corpus(head, 1)
    oversized_address = "0x" + "aa" * 20
    first_logs = corpus.receipts[identity("transaction", 1)]["logs"]
    first_logs.extend(dict(first_logs[1], address=oversized_address, logIndex=hex(i))
                      for i in range(2, 10))
    corpus.head = 0
    recover = threading.Event()
    accepted = defaultdict(list)
    rejected = []
    with ExitStack() as stack:
        storage, _ = stack.enter_context(database(adapter))

        def receive(job):
            if job["monitor_id"] == stalled and not recover.is_set():
                rejected.append(job)
                return 422
            accepted[job["monitor_id"]].append(job)
            return 204

        source, *_ = stack.enter_context(replay_server(corpus, False, receive))
        api, _ = process(stack, binary, storage, source, extra_env={"WEBHOOK_RETENTION_BYTES": str(limit)})
        http(api + "/chains", {"rpc_url": source})
        held_route = monitor(api, SIGNATURE, end_block=head)
        live_route = monitor(api, SIGNATURE, end_block=head)
        oversized = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=oversized_address,
                         signature=SIGNATURE, start_block=1, end_block=head))
        oversized_route = f"{api}/monitors/{oversized['id']}"
        stalled = http(held_route)["id"]
        healthy = http(live_route)["id"]
        corpus.head = head
        until(lambda: len(accepted[healthy]) == head, timeout, "healthy subscription under byte cap")
        until(lambda: "retention" in (http(api + f"/chains/{CHAIN_ID}/health")["last_error"] or ""),
              timeout, "visible retention pause")
        held = http(held_route)["cursor"]
        until(lambda: http(api + "/deliveries")["pending_deliveries"] == held,
              timeout, "healthy subscription acknowledged")
        status = http(api + "/deliveries")
        assert 0 < held < head and http(live_route)["completed"]
        assert status["blocked_subscriptions"] == 1 and 0 < status["pending_bytes"] <= limit
        failed, = http(api + "/deliveries/dead")
        assert failed["sequence"] == 1 and failed["http_status"] == 422 and len(rejected) == 1

        enable(held_route, False)
        revision = http(held_route + "/rebuild", {})["id"]
        until(lambda: http(f"{api}/monitors/{revision}")["completed"], timeout, "rebuild under byte cap")
        publication = f"{held_route}/revisions/{revision}/publish"
        try:
            http(publication, {})
        except RuntimeError as error:
            assert "409" in str(error) and "retention" in str(error)
        else:
            raise AssertionError("revision switched without capacity for its notification")
        assert http(held_route + "/results")["revision_id"] == stalled
        assert http(api + "/deliveries")["pending_deliveries"] == held

        recover.set()
        http(f"{api}/deliveries/{failed['subscription']}/1/redrive", {})
        until(lambda: http(api + "/deliveries")["pending_deliveries"] == 0,
              timeout, "draining the old revision before retrying publication")
        assert http(publication, {})["published"]
        enable(held_route, True)
        until(lambda: http(held_route)["completed"] and http(api + "/deliveries")["pending_deliveries"] == 0,
              timeout, "stalled subscription draining under byte cap")
        assert accepted[stalled][0] == rejected[0]
        change = accepted[stalled][held]
        assert change["operation"] == "revision_changed" and change["block_number"] == held
        assert change["previous_revision_id"] == stalled and change["revision_id"] == revision
        for monitor_id in (stalled, healthy):
            jobs = accepted[monitor_id]
            assert [job["sequence"] for job in jobs] == list(range(1, len(jobs) + 1))
            assert [job["block_number"] for job in jobs if job["operation"] == "apply"] == list(range(1, head + 1))
            assert len({job["delivery_id"] for job in jobs}) == len(jobs)
        assert http(oversized_route)["cursor"] is None
        assert http(oversized_route + "/coverage") == []
        assert http(oversized_route + "/results")["results"] == []
        assert not accepted[oversized["id"]]
        return dict(storage=adapter, binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    byte_limit_per_subscription=limit, cursor_at_retention=held,
                    pending_bytes_while_blocked=status["pending_bytes"],
                    healthy_deliveries=head, recovered_deliveries=head, final_pending=0,
                    oversized_block_rows=8, oversized_monitor_cursor=None, oversized_coverage_spans=0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    args = parser.parse_args()
    print(json.dumps(measure(args.binary.resolve(strict=True), args.storage), sort_keys=True))

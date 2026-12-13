"""Verify the address quickstart, mixed-monitor receipt recovery and publication parity."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
from urllib.parse import urlencode

from address_fixture import APPROVAL, ActivityCorpus, EVENT_EMITTER, words
from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, SIGNATURE, TRANSFER, identity
from failover import enable, process
from run import database, http, replay_server, until, verified_coverage


def paged(route, **filters):
    rows = []
    query = route + "/results?" + urlencode(dict(limit=1, **filters))
    page = http(query)
    watermark = page["watermark"]
    while True:
        assert page["watermark"] == watermark and len(page["results"]) <= 1
        rows.extend(page["results"])
        if not page["next_cursor"]:
            return rows
        assert len(rows) < 10, "pagination repeated a transaction"
        page = http(query + "&cursor=" + page["next_cursor"])


def verify_rows(rows, corpus):
    first = {"kind": "address_activity", "block_number": 7, "block_hash": identity("block", 7),
             "tx_hash": identity("transaction", 7), "transaction_index": 0, "generation": 0,
             "from": SENDER, "to": ADDRESS, "value_wei": "42", "succeeded": True,
             "roles": ["recipient"], "logs": [], "block_timestamp": 1700000007}
    assert rows[0] == first, rows[0]
    readme = (Path(__file__).resolve().parents[2] / "README.md").read_text()
    quickstart = readme.split("## Quickstart — track an address\n", 1)[1].split("\n## ", 1)[0]
    example = quickstart.split("```json\n", 1)[1].split("\n```", 1)[0]
    assert json.loads(example) == first, "README first result differs from the fixture"
    assert [(r["block_number"], r["transaction_index"]) for r in rows] == [
        (7, 0), (5, 1), (5, 0), (4, 0), (3, 0), (2, 0)]
    for row in rows:
        height = row["block_number"]
        assert row["tx_hash"] == corpus.by_block[height][row["transaction_index"]]
        assert row["block_hash"] == identity("block", height)
        assert row["block_timestamp"] == int(corpus.block(height, False)["timestamp"], 16)
        originals = corpus.receipts[row["tx_hash"]]["logs"]
        for log in row["logs"]:
            original = originals[log["log_index"]]
            assert [log[k] for k in ("emitter", "topics", "data")] == [
                original[k] for k in ("address", "topics", "data")]
    _, _, third_party, failed, deployment, self_transfer = rows
    assert (failed["from"], failed["to"], failed["value_wei"], failed["succeeded"],
            failed["roles"]) == (ADDRESS, RECIPIENT, "0", False, ["sender"])
    assert deployment["to"] is None and deployment["succeeded"]
    assert deployment["roles"] == ["created_contract"]
    assert self_transfer["roles"] == ["sender", "recipient", "emitter", "token_from", "token_to"]
    assert [l["log_index"] for l in self_transfer["logs"]] == [0, 1, 2]
    anonymous, transfer, malformed = self_transfer["logs"]
    assert anonymous["topics"] == [] and anonymous["token"] is None
    assert malformed["token"] is None and malformed["roles"] == ["emitter"]
    assert transfer["token"] == dict(standard="erc20", event="Transfer", values=["5"],
                                    participants={"token_from": ADDRESS, "token_to": ADDRESS})
    assert third_party["from"] != ADDRESS and third_party["to"] != ADDRESS
    assert third_party["roles"] == ["token_to", "token_spender", "token_approved", "token_operator"]
    assert [l["log_index"] for l in third_party["logs"]] == list(range(6))
    tokens = [l["token"] for l in third_party["logs"]]
    assert [(t["standard"], t["event"]) for t in tokens] == [
        ("erc20", "Approval"), ("erc721", "Transfer"), ("erc721", "Approval"),
        ("erc721_or_erc1155", "ApprovalForAll"), ("erc1155", "TransferSingle"),
        ("erc1155", "TransferBatch")]
    assert tokens[0]["values"] == ["100"] and tokens[1]["token_ids"] == tokens[2]["token_ids"] == ["77"]
    assert tokens[3]["approved"] is True
    assert tokens[4]["token_ids"] == ["9"] and tokens[4]["values"] == ["10"]
    assert tokens[5]["token_ids"] == ["1", "2"] and tokens[5]["values"] == ["12", "14"]


def compare_rebuild(api, route, rows):
    shadow = http(route + "/rebuild", {})["id"]
    until(lambda: http(f"{api}/monitors/{shadow}")["completed"], 30, "clean monitor rebuild")
    report = http(f"{route}/revisions/{shadow}/publish", {})
    assert report["matches"] and report["published"] and report["original_rows"] == len(rows)
    assert [dict(row, generation=0) for row in paged(route)] == rows
    return report["original_digest"]


def delivery_identities(deliveries, monitor_id, heights, rows):
    observed = [delivery for delivery in deliveries
                if delivery["monitor_id"] == monitor_id and delivery["operation"] == "apply"]
    assert [delivery["block_number"] for delivery in observed] == heights
    identities = []
    for seq, delivery in enumerate(observed, 1):
        assert delivery["delivery_id"].endswith(f"-{CHAIN_ID}-{monitor_id}/{seq}")
        assert delivery["sequence"] == seq
        for item in delivery["results"]:
            row = dict(item, block_hash=delivery["block_hash"], block_number=delivery["block_number"],
                       generation=delivery["generation"])
            assert row in rows
            identities.append([seq, monitor_id, item["transaction_index"], item["tx_hash"]])
    assert len(identities) == len(set(item[-1] for item in identities)) == len(rows)
    return identities


def run(binary, storage, webhook):
    corpus = ActivityCorpus()
    corpus.head = 6
    definition = dict(chain_id=CHAIN_ID, kind="address_activity", address=ADDRESS, start_block=1, end_block=7)
    manifest = dict(version=1, name="quickstart", monitor=definition)
    with ExitStack() as stack:
        url, _ = stack.enter_context(database(storage))
        source, _, methods, deliveries, _ = stack.enter_context(replay_server(corpus, False))
        api, proc = process(stack, binary, url, source)
        http(api + "/chains", dict(rpc_url=source, enabled=False))
        plan = http(api + "/manifests/plan", manifest)
        assert plan["history_probe"]["checked"] == "full_block_and_all_receipts"
        assert plan["abi_hash"] is None and plan["target_hash"] is None
        created = http(api + "/monitors", definition)
        assert created["kind"] == "address_activity" and "decode_policy" not in created
        main = created["id"]
        other_manifest = dict(manifest, name="empty", monitor=dict(definition, address="0x" + "44" * 20))
        other = http(api + "/manifests/apply", other_manifest)["id"]
        assert http(api + "/manifests/apply", other_manifest)["id"] == other
        event = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=EVENT_EMITTER,
                     signature=SIGNATURE, start_block=1, end_block=7))["id"]
        corpus.missing = 6
        corpus.block_reads.clear()
        corpus.receipt_reads.clear()
        enable(f"{api}/chains/{CHAIN_ID}", True)
        route = f"{api}/monitors/{main}"
        until(lambda: http(route)["cursor"] == 5 and http(api + "/status")["chains"][0]["blocked_ranges"],
              30, "missing receipt holds address monitors before block 6")
        blocked_metric = f'parseon_worker_blocked_lanes{{chain_id="{CHAIN_ID}"}} 1'
        assert blocked_metric in http(api + "/metrics")
        assert verified_coverage(route, 5)[-1]["through_block"] == 5
        assert http(f"{api}/monitors/{other}")["cursor"] == 5
        event_route = f"{api}/monitors/{event}"
        until(lambda: http(event_route)["cursor"] == 6, 30, "independent block 6 event publication")
        verified_coverage(event_route, 6)
        before_events = paged(event_route)
        assert [(row["block_number"], row["tx_hash"]) for row in before_events] == [
            (6, identity("transaction", 6))]
        assert all(corpus.block_reads[h] == 1 for h in range(1, 6))
        assert corpus.receipt_reads[1] == 0
        assert all(corpus.receipt_reads[h] == 1 for h in range(2, 6))
        before = paged(route)
        enable(f"{api}/monitors/{other}", False)
        proc.terminate()
        proc.wait(timeout=15)
        corpus.fallback = True
        previous_receipts = methods["eth_getTransactionReceipt"]
        api, _ = process(stack, binary, url, source)
        route = f"{api}/monitors/{main}"
        event_route = f"{api}/monitors/{event}"
        corpus.head = 7
        until(lambda: methods["eth_getTransactionReceipt"] > previous_receipts, 15, "transaction receipt fallback")
        until(lambda: http(event_route)["completed"], 30, "independent event publication after restart")
        assert http(route)["cursor"] == 5 and paged(route) == before
        events = paged(event_route)
        assert events[1:] == before_events
        assert [(row["block_number"], row["block_hash"], row["tx_hash"], row["params"]) for row in events] == [
            (height, identity("block", height), identity("transaction", height),
             {"from": SENDER, "to": RECIPIENT, "value": str(height)}) for height in (7, 6)]
        verified_coverage(event_route, 7)
        corpus.wrong_position = True
        corpus.missing = None
        until(lambda: "receipt transaction identity mismatch" in (http(api + "/status")["chains"][0]["last_error"] or ""),
              30, "misplaced receipt holds a zero-match height")
        assert http(route)["cursor"] == 5 and paged(route) == before
        corpus.wrong_position = False
        until(lambda: http(route)["completed"], 30, "restart resumes from missing receipt")
        rows = paged(route)
        verify_rows(rows, corpus)
        assert rows[1:] == before
        verified_coverage(route, 7)
        other_route = f"{api}/monitors/{other}"
        assert http(other_route)["cursor"] == 5
        enable(other_route, True)
        until(lambda: http(other_route)["completed"], 30, "empty monitor completes on resume")
        assert paged(other_route) == [] and http(other_route)["cursor"] == 7
        verified_coverage(other_route, 7)
        comparison = compare_rebuild(api, route, rows)
        event_comparison = compare_rebuild(api, event_route, events)
        identities = []
        if webhook:
            until(lambda: sum(d["operation"] == "apply" for d in deliveries) >= 7,
                  30, "signed address and event deliveries")
            assert {delivery["monitor_id"] for delivery in deliveries} == {main, event}
            identities = delivery_identities(deliveries, main, [2, 3, 4, 5, 7], rows)
            identities.extend(delivery_identities(deliveries, event, [6, 7], events))
        digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
        event_digest = hashlib.sha256(json.dumps(events, sort_keys=True).encode()).hexdigest()
        return dict(rows=len(rows), result_digest=digest, comparison_digest=comparison,
                    event_rows=len(events), event_digest=event_digest, event_comparison_digest=event_comparison,
                    webhook_identities=identities)


def filter_replay(binary, storage, webhook):
    corpus = ActivityCorpus()
    token = "0x" + "77" * 20
    for height in (2, 4, 5):
        corpus.transactions[identity("transaction", height)]["value"] = "0x2a"
    corpus.log(2, token, [TRANSFER, words(ADDRESS), words(ADDRESS)], words(5))
    corpus.log(5, token, [APPROVAL, words(RECIPIENT), words(ADDRESS)], words(15))
    corpus.log(5, EVENT_EMITTER, [TRANSFER, words(RECIPIENT), words(ADDRESS)], words(23))
    receive = dict(activity=dict(succeeded=True, role="token_to", min_value_wei="42",
                                token_log=dict(contract=token, event="Transfer", role="token_to")))
    attempted = dict(activity=dict(role="sender", min_value_wei="42", max_value_wei="42"))
    reverted = dict(activity=dict(attempted["activity"], succeeded=False))
    successful = dict(activity=dict(attempted["activity"], succeeded=True))
    with ExitStack() as stack:
        url, _ = stack.enter_context(database(storage))
        source, _, _, deliveries, _ = stack.enter_context(replay_server(corpus, False))
        api, _ = process(stack, binary, url, source)
        http(api + "/chains", dict(rpc_url=source, enabled=False))
        definition = dict(chain_id=CHAIN_ID, kind="address_activity", address=ADDRESS, start_block=1, end_block=7)
        manifest = dict(version=1, name="activity-rules", monitor=definition)
        original = http(api + "/manifests/apply", manifest)["id"]
        filtered = http(api + "/monitors", dict(definition, filter=receive))["id"]
        original_route, filtered_route = [f"{api}/monitors/{monitor}" for monitor in (original, filtered)]
        enable(f"{api}/chains/{CHAIN_ID}", True)
        until(lambda: all(http(route)["completed"] for route in (original_route, filtered_route)),
              30, "filtered and unfiltered address replays")
        rows = paged(original_route)
        assert len(rows) == 6
        def hashes(heights):
            return [identity("transaction", height) for height in heights]
        for expression, heights in [(receive, [2]), (attempted, [4, 2]), (reverted, [4]), (successful, [2])]:
            expected = hashes(heights)
            previews = []
            for row in rows:
                activity = {key: row[key] for key in ("from", "to", "value_wei", "succeeded", "roles", "logs")}
                sample = dict(kind="address_activity", address=ADDRESS, block_number=row["block_number"],
                              tx_hash=row["tx_hash"], activity=activity)
                if http(api + "/filters/preview", dict(filter=expression, sample=sample))["matches"]:
                    previews.append(row["tx_hash"])
            queried = paged(original_route, activity_filter=json.dumps(expression))
            assert previews == [row["tx_hash"] for row in queried] == expected
        kept = paged(filtered_route)
        assert kept == [row for row in rows if row["tx_hash"] in hashes([2])]
        assert paged(filtered_route, tx_hash=hashes([2])[0]) == kept
        assert paged(filtered_route, tx_hash=hashes([4])[0]) == []
        assert paged(filtered_route, activity_filter=json.dumps(reverted)) == []
        assert [log["log_index"] for log in kept[0]["logs"]] == [0, 1, 2, 3]
        assert kept[0]["block_timestamp"] == 1700000002
        verified_coverage(filtered_route, 7)

        changed = dict(manifest, monitor=dict(definition, filter=receive))
        revision = http(original_route + "/revisions", changed)["id"]
        until(lambda: http(f"{api}/monitors/{revision}")["completed"], 30, "revised activity filter")
        candidate = f"{original_route}/revisions/{revision}"
        assert [dict(row, generation=0) for row in paged(candidate)] == kept
        report = http(candidate + "/compare", {})
        assert not report["matches"] and (report["original_rows"], report["shadow_rows"]) == (6, 1)
        published = http(candidate + "/publish?accept_comparison=" + report["comparison_id"], {})
        assert published["published"] and [dict(row, generation=0) for row in paged(original_route)] == kept
        assert paged(f"{original_route}/revisions/{original}") == rows
        identities = []
        if webhook:
            until(lambda: any(d["monitor_id"] == filtered for d in deliveries), 30, "signed filtered delivery")
            identities = delivery_identities(deliveries, filtered, [2], kept)
        return dict(matched=hashes([2]), comparison_id=report["comparison_id"], webhook_identities=identities)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--webhook", action="store_true")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    print(json.dumps(dict(receipt_recovery=run(binary, args.storage, args.webhook),
                          activity_filters=filter_replay(binary, args.storage, args.webhook)), sort_keys=True))

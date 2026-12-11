"""Verify the README transaction, complete-receipt retry, publication and webhook parity."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path

from address_fixture import ActivityCorpus
from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, identity
from failover import enable, process
from run import database, http, replay_server, until, verified_coverage


def paged(route):
    rows = []
    query = route + "/results?limit=1"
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
             "roles": ["recipient"], "logs": []}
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


def run(binary, storage, webhook):
    corpus = ActivityCorpus()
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
        corpus.missing = 6
        corpus.block_reads.clear()
        corpus.receipt_reads.clear()
        enable(f"{api}/chains/{CHAIN_ID}", True)
        route = f"{api}/monitors/{main}"
        until(lambda: http(route)["cursor"] == 5 and http(api + "/status")["chains"][0]["blocked_ranges"],
              30, "missing receipt holds both monitors before block 6")
        assert verified_coverage(route, 5)[-1]["through_block"] == 5
        assert http(f"{api}/monitors/{other}")["cursor"] == 5
        assert all(corpus.block_reads[h] == corpus.receipt_reads[h] == 1 for h in range(1, 6))
        before = paged(route)
        enable(f"{api}/monitors/{other}", False)
        proc.terminate()
        proc.wait(timeout=15)
        corpus.fallback = True
        previous_singles = methods["eth_getTransactionReceipt"]
        api, _ = process(stack, binary, url, source)
        route = f"{api}/monitors/{main}"
        until(lambda: methods["eth_getTransactionReceipt"] > previous_singles, 15, "per-transaction fallback")
        assert http(route)["cursor"] == 5 and paged(route) == before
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
        shadow = http(route + "/rebuild", {})["id"]
        until(lambda: http(f"{api}/monitors/{shadow}")["completed"], 30, "address activity rebuild")
        report = http(f"{route}/revisions/{shadow}/publish", {})
        assert report["matches"] and report["published"] and report["original_rows"] == len(rows)
        rebuilt = paged(route)
        assert [dict(r, generation=0) for r in rebuilt] == rows
        identities = []
        if webhook:
            until(lambda: len(deliveries) >= 5, 30, "signed activity deliveries")
            assert [d["block_number"] for d in deliveries] == [2, 3, 4, 5, 7]
            for seq, delivery in enumerate(deliveries, 1):
                assert delivery["delivery_id"].endswith(f"-{CHAIN_ID}-{main}/{seq}")
                assert (delivery["monitor_id"], delivery["sequence"]) == (main, seq)
                for item in delivery["results"]:
                    row = dict(item, block_hash=delivery["block_hash"], block_number=delivery["block_number"],
                               generation=delivery["generation"])
                    assert row in rows
                    identities.append([seq, main, item["transaction_index"], item["tx_hash"]])
            assert len(identities) == len(set(i[-1] for i in identities)) == len(rows)
        digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
        return dict(rows=len(rows), result_digest=digest, comparison_digest=report["original_digest"],
                    webhook_identities=identities)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--webhook", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve(strict=True), args.storage, args.webhook), sort_keys=True))

"""Replay externally encoded ABI fragments and compare strict, quarantined and topic-scoped results."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, SIGNATURE, TRANSFER, Corpus, identity
from failover import monitor, process
from run import database, docker, http, replay_server, until


def padded(address):
    return "0x" + address[2:].zfill(64)


class AbiCorpus(Corpus):
    def __init__(self, fixtures):
        super().__init__(6, 1)
        self.filters = []
        tx = identity("transaction", 3)
        example = self.receipts[tx]["logs"][1]
        logs = self.receipts[tx]["logs"]
        # A nonmatching topic and malformed payload must still reach a broad quarantine monitor.
        logs.append(dict(example, topics=[TRANSFER, padded(RECIPIENT), padded(SENDER)], data="0x09", logIndex="0x2"))
        logs.append(dict(example, topics=[fixtures["transfer_batch"]["topic"], padded(ADDRESS), padded(SENDER),
                        padded(RECIPIENT)], data=fixtures["transfer_batch"]["data"], logIndex="0x3"))
        logs.append(dict(example, topics=[fixtures["composite"]["topic"], fixtures["composite"]["keys_hash"]],
                         data="0x", logIndex="0x4"))
        self.transactions[tx]["input"] = fixtures["router"]["input"]

    def rpc(self, method, params):
        if method == "eth_getLogs":
            self.filters.append(params[0].copy())
        return super().rpc(method, params)


def run(binary, adapter):
    fixtures = json.loads((Path(__file__).parent / "abi-fixtures.json").read_text())
    maximum = str(2**256 - 1)
    corpus = AbiCorpus(fixtures)
    with ExitStack() as stack:
        storage, container = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False))
        api, _ = process(stack, binary, storage, source)
        http(api + "/chains", dict(rpc_url=source))
        def add(signature, **opts):
            route = monitor(api, signature, end_block=6, **opts)
            until(lambda: http(route)["completed"], 12, f"completing {signature}")
            return route, http(route + "/results")["results"]

        scoped, rows = add(SIGNATURE, filter=dict(field="topics.from", op="eq", value=SENDER))
        assert len(rows) == 6 and not http(scoped + "/exceptions")["items"]
        assert any(padded(SENDER) in json.dumps(req["topics"][1:])
                   for req in corpus.filters if len(req.get("topics", [])) > 1), corpus.filters
        for values in ([SENDER, RECIPIENT], [RECIPIENT, SENDER]):
            contradictory, empty = add(SIGNATURE, filter={"and":[dict(field="topics.from",op="eq",value=v) for v in values]})
            assert not empty and not http(contradictory + "/exceptions")["items"]
        broad, all_rows = add(SIGNATURE, decode_policy="quarantine")
        assert len(all_rows) == 6 and http(broad + "/exceptions")["unresolved_count"] == 1
        strict = monitor(api, SIGNATURE, end_block=6,
                         filter=dict(field="params.from", op="eq", value=SENDER))
        batch, batches = add("event TransferBatch(address indexed operator,address indexed from,address indexed to,uint256[] ids,uint256[] values)")
        row, = batches
        assert row["params"] == {"operator": ADDRESS, "from": SENDER, "to": RECIPIENT,
                                 "ids": ["1","2"], "values": [maximum,"7"]}
        overloaded = dict(fixtures["router"]["abi"],inputs=[{"name":"amount","type":"uint256"}])
        _, calls = add(dict(abi=[overloaded,fixtures["router"]["abi"]], item="function route((address,uint256[2]))"))
        call, = calls
        assert call["params"] == {"args": [RECIPIENT, [maximum, "7"]]} and call["from"] == SENDER
        _, composite = add("event Composite(bytes32[2] indexed keys)",
                            filter=dict(field="topics.keys", op="eq", value=fixtures["composite"]["keys_hash"]))
        hashed, = composite
        assert hashed["params"] == {"keys": {"topic_hash": fixtures["composite"]["keys_hash"]}}
        assert (http(strict)["cursor"] or 0) < 3 and not http(batch + "/exceptions")["items"]
        filtered, kept = add(SIGNATURE, decode_policy="quarantine", filter=dict(field="params.value", op="gt", value="3"))
        assert [r["block_number"] for r in kept] == [6, 5, 4]
        assert http(filtered + "/exceptions")["unresolved_count"] == 1
        assert all(span["filter_rejections_tracked"] for span in http(filtered + "/coverage"))
        first = http(filtered + "/rejections?limit=1")
        rest = http(filtered + "/rejections?limit=2&after=" + first["next"])
        rejected = first["items"] + rest["items"]
        assert rest["next"] is None
        for height, item in enumerate(rejected, 1):
            assert (item["block_number"], item["transaction_index"], item["log_index"]) == (height, 0, 1)
            assert item["block_hash"] == identity("block", height)
            assert item["transaction_hash"] == identity("transaction", height)
            assert item["monitor_id"] == first["revision"]
        assert len(rejected) == 3
        assert http(scoped + "/rejections")["items"] == []
        assert http(contradictory + "/rejections")["items"] == []
        call_filter, kept_calls = add(fixtures["router"]["abi"], filter=dict(field="tx.from", op="eq", value=RECIPIENT))
        rejected_call, = http(call_filter + "/rejections")["items"]
        assert not kept_calls and rejected_call["transaction_hash"] == identity("transaction", 3)
        assert rejected_call["log_index"] is None
        probe_log = corpus.receipts[identity("transaction", 1)]["logs"][1]
        probe_log["logIndex"] = "0xf"
        divergent = http(filtered + "/rebuild", {})["id"]
        until(lambda: http(f"{api}/monitors/{divergent}")["completed"], 12, "completed altered rejection replay")
        report = http(f"{filtered}/revisions/{divergent}/compare", {})
        assert report["original_digest"] == report["shadow_digest"] and report["exceptions_match"]
        assert not report["matches"] and not report["rejections"]["matches"]
        assert report["rejections"]["verified_from"] == 1
        assert report["rejections"]["original_count"] == report["rejections"]["shadow_count"] == 3
        try:
            http(f"{filtered}/revisions/{divergent}/publish", {})
        except RuntimeError as err:
            assert "409" in str(err)
        else:
            raise AssertionError("published a replay with a different rejected position")
        with urlopen(Request(f"{api}/monitors/{divergent}", method="DELETE"), timeout=15) as response:
            assert response.status == 204
        if adapter == "postgres":
            remaining = docker("exec", container, "psql", "-U", "postgres", "-XAtqc",
                               f"SELECT count(*) FROM filter_rejections WHERE monitor_id={divergent}")
        else:
            remaining = docker("exec", container, "mongosh", "--quiet", "parseon", "--eval",
                               f"db.filter_rejections.countDocuments({{monitor_id:{divergent}}})")
        assert int(remaining) == 0, "deleted revision retained filter rejections"
        probe_log["logIndex"] = "0x1"
        revision = http(filtered + "/rebuild", {})["id"]
        until(lambda: http(f"{api}/monitors/{revision}")["completed"], 12, "completed rejection replay")
        report = http(f"{filtered}/revisions/{revision}/publish", {})
        assert report["matches"] and report["published"]
        try:
            http(filtered + "/rejections?after=" + first["next"])
        except RuntimeError as err:
            assert "409" in str(err) and "stale_cursor" in str(err)
        else:
            raise AssertionError("rejection page position survived a revision switch")
        digest = hashlib.sha256(json.dumps([row,call,hashed],sort_keys=True,separators=(",",":")).encode()).hexdigest()
        return dict(storage=adapter, digest=digest, scoped_transfers=len(rows),
                    broad_exceptions=1, erc1155_rows=1, router_calls=1, indexed_composites=1,
                    filtered_events=len(rejected), filtered_calls=1,
                    rejection_digest=report["rejections"]["original_digest"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres","mongodb"], required=True)
    opts = parser.parse_args()
    print(json.dumps(run(opts.binary.resolve(strict=True), opts.storage), sort_keys=True))

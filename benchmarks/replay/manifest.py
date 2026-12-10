"""Verify monitor manifests against a running binary and an isolated storage service."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, TRANSFER, Corpus
from run import database, docker, replay_server, until


PROXY = "0x" + "44" * 20
SIGNED_TOPIC = "0x11b814b68db1b09e3efaa8be019fad3f104fa3e343a05c231a0771d2faea5b7e"
UNSIGNED = [0, 9, 10, 2**255, 2**256 - 1]
SIGNED = [-(2**255), -10, -1, 0, 2**255 - 1]


class ManifestCorpus(Corpus):
    def rpc(self, method, params):
        if method == "eth_getBlockByNumber" and params[0] == "0x9":
            raise ValueError("archive history pruned")
        return super().rpc(method, params)


def numeric_corpus():
    corpus = ManifestCorpus(20, 2)
    for height, unsigned, signed in zip(range(12, 21, 2), UNSIGNED, SIGNED):
        tx, = corpus.by_block[height]
        logs = corpus.receipts[tx]["logs"]
        logs[1]["data"] = f"0x{unsigned:064x}"
        logs.append(dict(logs[1], topics=[SIGNED_TOPIC], logIndex="0x2", data=f"0x{signed % 2**256:064x}"))
    tx, = corpus.by_block[12]
    logs = corpus.receipts[tx]["logs"]
    old = dict(logs[1], address=PROXY, logIndex="0x3", data=f"0x{42:064x}")
    logs.extend([old, dict(old, logIndex="0x4", topics=old["topics"] + [f"0x{64:064x}"], data="0x")])
    return corpus


def numeric_queries(http, monitor_id, field, numbers):
    from operator import eq, gt, ge, lt, le
    for op, predicate in (("eq", eq), ("gt", gt), ("gte", ge), ("lt", lt), ("lte", le)):
        for value in numbers:
            rows = http(f"/monitors/{monitor_id}/results?field={field}&op={op}&value={value}")["results"]
            actual = sorted(int(row["params"][field]) for row in rows)
            assert actual == [n for n in numbers if predicate(n, value)], (op, value, actual)
    path = f"/monitors/{monitor_id}/results?field={field}&op=gte&value={numbers[0]}&limit=1"
    token = http(path)["next_cursor"]
    assert token and http(path + "&cursor=" + token)["results"]
    try:
        http(path.replace("op=gte", "op=gt") + "&cursor=" + token)
    except HTTPError as error:
        assert error.code == 400
    else:
        raise AssertionError("cursor accepted another predicate")


def proxy_upgrade(http, operator):
    switch = {"block_number": 12, "transaction_index": 0, "log_index": 4}
    configs = [
        ("v1", SIGNATURE, {"start_block": 12, "activation": {"until": switch}}, "42", 3),
        ("v2", SIGNATURE.replace("uint256 value", "uint256 indexed value"),
         {"end_block": 12, "activation": {"from": switch}}, "64", 4),
    ]
    for revision, abi, bounds, value, log_index in configs:
        manifest = {"version": 1, "name": f"proxy-{revision}", "monitor": dict(
            chain_id=CHAIN_ID, address=PROXY, signature=abi, **bounds)}
        plan = http("/manifests/plan", operator, manifest)
        assert plan["start_block"] == plan["scan_through"] == 12
        monitor = http("/manifests/apply", operator, manifest)
        assert monitor["abi_hash"] == plan["abi_hash"]
        for key, bound in bounds["activation"].items():
            assert monitor["activation"][key] == bound
        route = f"/monitors/{monitor['id']}"
        until(lambda: http(route)["completed"], 12, "same-transaction proxy ABI activation")
        row, = http(route + "/results")["results"]
        assert (row["params"]["value"], row["block_number"], row["transaction_index"], row["log_index"]) == (value, 12, 0, log_index)
        assert http(route + "/exceptions")["unresolved_count"] == 0


def verify(binary, adapter, webhook):
    binary = Path(binary).resolve(strict=True)
    with ExitStack() as stack:
        url, container = stack.enter_context(database(adapter))
        source, _, _, deliveries, _ = stack.enter_context(replay_server(numeric_corpus(), False))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            listen = f"127.0.0.1:{sock.getsockname()[1]}"
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
        admin, operator, reader = ("a" * 32, "o" * 32, "r" * 32)
        env = dict(PATH=os.environ["PATH"], HOME=str(directory), HTTP_LISTEN=listen,
                   STORAGE_URL=url, ADMIN_TOKEN=admin, OPERATOR_TOKEN=operator, READER_TOKEN=reader,
                   MAX_OPERATOR_BACKFILL="10", RPC_ALLOWED_ORIGINS=source, RUST_LOG="warn",
                   WEBHOOK_URL=source + "/webhook", WEBHOOK_SECRET="replay-secret")
        server = subprocess.Popen([binary], env=env, cwd=directory, stdout=log, stderr=log)
        def stop():
            if server.poll() is None:
                server.send_signal(signal.SIGTERM)
                server.wait(timeout=35)
        stack.callback(stop)

        def http(path, token=reader, body=None, method=None):
            data = None if body is None else json.dumps(body).encode()
            request = Request(f"http://{listen}{path}", data=data, method=method, headers={
                "Content-Type": "application/json", "Authorization": f"Bearer {token}"})
            with urlopen(request, timeout=12) as response:
                return json.load(response)

        def ready():
            if server.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read())
            try:
                return http("/readyz")
            except URLError:
                return False
        until(ready, 30, "management listener startup")
        http("/chains", admin, dict(rpc_url=source, enabled=True))
        manifest = {"version": 1, "name": "sample-v1", "monitor": dict(
            chain_id=CHAIN_ID, address=ADDRESS, signature=SIGNATURE, start_block=11, end_block=20)}
        path = directory / "monitor.json"
        path.write_text(json.dumps(manifest))
        def cli(operation, token):
            raw = subprocess.check_output([binary, operation, path], cwd=directory,
                env={"PATH": os.environ["PATH"], "PARSEON_API_TOKEN": token,
                     "PARSEON_API_URL": f"http://{listen}"})
            return json.loads(raw)
        plan = cli("plan", reader)
        assert plan["action"] == "create" and plan["estimated_heights"] == 10 and plan["target_hash"] == TRANSFER
        probe = plan["history_probe"]
        assert probe["status"] == "sampled" and probe["source"] == "json-rpc"
        assert probe["block_number"] == 11 and probe["checked"] == "header_and_hash_pinned_logs"
        for name, signature, height, status, checked in [
                ("pruned", SIGNATURE, 9, "pruned", None),
                ("call", "function claim()", 12, "sampled", "full_block_and_one_receipt"),
                ("empty-call", "function claim()", 11, "partial", "full_block_without_call_transactions"),
                ("future", SIGNATURE, 21, "nothing_pending", None)]:
            check = dict(version=1, name=name, monitor=dict(chain_id=CHAIN_ID, address=ADDRESS,
                signature=signature, start_block=height, end_block=height))
            sample = http("/manifests/plan", reader, check)["history_probe"]
            assert sample["status"] == status and sample["checked"] == checked, sample
        with ThreadPoolExecutor(max_workers=8) as pool:
            rows = list(pool.map(lambda _: cli("apply", operator), range(8)))
        ids = {row["id"] for row in rows}
        assert len(ids) == 1 and len(http("/monitors")) == 1
        monitor_id, = ids
        assert rows[0]["abi_fragment"] == SIGNATURE and rows[0]["abi_hash"] == plan["abi_hash"]
        until(lambda: http(f"/monitors/{monitor_id}")["completed"], 12, "completed monitor")
        assert cli("plan", reader)["estimated_heights"] == 0
        http(f"/monitors/{monitor_id}", operator, dict(enabled=False), "PATCH")
        assert cli("apply", operator)["enabled"] is False
        manifest["monitor"]["start_block"] = 1
        path.write_text(json.dumps(manifest))
        assert cli("plan", reader)["action"] == "conflict"
        for name, status in [("sample-v1", 409), ("exceeds-operator-quota", 400)]:
            manifest["name"] = name
            try:
                http("/manifests/apply", operator, manifest)
            except HTTPError as error:
                assert error.code == status, error.read()
            else:
                raise AssertionError(f"expected rejection of {name}")
        assert len(http("/monitors")) == 1
        def rebuild(*options):
            data = subprocess.check_output([binary, "rebuild", str(monitor_id), *options], cwd=directory,
                env={"PATH": os.environ["PATH"], "PARSEON_API_TOKEN": admin, "PARSEON_API_URL": f"http://{listen}"})
            return json.loads(data)
        original = http(f"/monitors/{monitor_id}/results?limit=1")
        shadow = rebuild()["id"]
        assert shadow != monitor_id and rebuild()["id"] == shadow
        until(lambda: http(f"/monitors/{shadow}")["completed"], 12, "completed shadow")
        compared = rebuild("--revision", str(shadow))
        assert compared["matches"] and compared["original_rows"] == compared["shadow_rows"] == 5
        assert compared["original_digest"] == compared["shadow_digest"]
        assert rebuild("--revision", str(shadow), "--publish")["published"]
        assert http(f"/monitors/{monitor_id}/results")["revision_id"] == shadow
        assert http(f"/monitors/{monitor_id}/revisions/{monitor_id}/results")["revision_id"] == monitor_id
        try:
            http(f"/monitors/{monitor_id}/results?limit=1&cursor={original['next_cursor']}")
        except HTTPError as error:
            assert error.code == 409
        else:
            raise AssertionError("cursor survived revision switch")
        try:
            http(f"/monitors/{shadow}", admin, method="DELETE")
        except HTTPError as error:
            assert error.code == 409
        else:
            raise AssertionError("deleted published revision")
        published_token = http(f"/monitors/{monitor_id}/results?limit=1")["next_cursor"]
        http(f"/monitors/{monitor_id}", operator, dict(enabled=True), "PATCH")
        try:
            http(f"/monitors/{monitor_id}/results?limit=1&cursor={published_token}")
        except HTTPError as error:
            assert error.code == 409 and json.load(error)["code"] == "stale_cursor"
        else:
            raise AssertionError("cursor survived a logical monitor generation change")
        if webhook:
            until(lambda: len(deliveries) >= 5, 12, "delivery of original monitor batches")
            assert all(item["monitor_id"] == monitor_id for item in deliveries)
        signed_id = http("/monitors", operator, dict(chain_id=CHAIN_ID, address=ADDRESS,
            signature="event Signed(int256 amount)", start_block=11, end_block=20))["id"]
        until(lambda: http(f"/monitors/{signed_id}")["completed"], 12, "completed signed monitor")
        numeric_queries(http, monitor_id, "value", UNSIGNED)
        numeric_queries(http, signed_id, "amount", SIGNED)
        for target, expected in ((f"/chains/{CHAIN_ID}/deletion-impact", {"monitors": 3, "result_rows": 15}),
                                 (f"/monitors/{signed_id}/deletion-impact", {"monitors": 1, "result_rows": 5})):
            assert http(target, admin) == expected
            try:
                http(target, operator)
            except HTTPError as error:
                assert error.code == 403
            else:
                raise AssertionError("deletion preview was available outside admin scope")
        health = http(f"/chains/{CHAIN_ID}/health")
        assert health["commit_age_seconds"] >= 0 and health["last_successful_commit_at"]
        assert health["lag_blocks"] == 0 and health["blocked_ranges"] == []
        if adapter == "mongodb":
            stop()
            docker("exec", container, "mongosh", "--quiet", "parseon", "--eval",
                   "db.results.updateMany({},{$unset:{numeric_keys:1}});db.parseon_metadata.updateOne({_id:'schema'},{$set:{version:1}})")
            server = subprocess.Popen([binary], env=env, cwd=directory, stdout=log, stderr=log)
            until(ready, 30, "v2 numeric key migration")
            numeric_queries(http, monitor_id, "value", UNSIGNED)
            numeric_queries(http, signed_id, "amount", SIGNED)
        proxy_upgrade(http, operator)
        stop()
        assert server.returncode == 0
        print(f"{adapter}: manifest plan, concurrent apply, shadow verification and publication, signed/unsigned range queries, quota and SIGTERM passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--webhook", action="store_true", help="Verify shadow deliveries stay suppressed on a webhook build")
    args = parser.parse_args()
    verify(args.binary, args.storage, args.webhook)

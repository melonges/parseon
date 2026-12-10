"""Verify the real finalized USDC fixtures through Parseon's HTTP API and PostgreSQL."""

import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlencode

from archive_trial import DATASETS, digest, full_receipt_sample, post
from competitors import local_port
from corpus import SIGNATURE
from run import database, http, until

MEASUREMENTS = Path(__file__).parent / "measurements"
BASE_ENDPOINTS = {
    "base-official": "https://mainnet.base.org",
    "base-tenderly": "https://gateway.tenderly.co/public/base",
}


def independent_sample(dataset, reference):
    chain, rpc_url, contract = DATASETS[dataset]

    def rpc(method, *params):
        payload = dict(jsonrpc="2.0", id=1, method=method, params=params)
        response = json.loads(post(rpc_url, payload))
        if "error" in response or response.get("result") is None:
            raise RuntimeError(f"{method} returned an error or missing data")
        return response["result"]

    assert int(rpc("eth_chainId"), 16) == chain
    start, end = reference["first"], reference["last"]
    raw, anchors, parents = full_receipt_sample(rpc, start, end, contract)
    assert (anchors, len(raw), digest(sorted(raw))) == (reference["anchors"], reference["rows"], reference["digest"])
    expected = []
    for height, tx_index, log_index, tx_hash, emitter, topics, data in raw:
        assert len(topics) == 3 and all(len(topic) == 66 and int(topic[2:26], 16) == 0 for topic in topics[1:])
        assert len(data) == 66
        expected.append(dict(kind="event", block_number=height, transaction_index=tx_index, log_index=log_index,
                             block_hash=anchors[height - start], emitter=emitter, tx_hash=tx_hash, generation=0,
                             params=dict(value=str(int(data, 16)), **{"from": "0x" + topics[1][-40:], "to": "0x" + topics[2][-40:]})))
    expected.sort(key=lambda row: (row["block_number"], row["log_index"], row["tx_hash"]), reverse=True)
    return expected, parents


def verify_results(route, row, reference, expected, parents):
    rows = []
    cursor = None
    watermark = dict(height=reference["last"], hash=reference["anchors"][-1], generation=0)
    while True:
        params = dict(limit=19)
        if cursor:
            params["cursor"] = cursor
        page = http(route + "/results?" + urlencode(params))
        assert page["watermark"] == watermark and page["chain_id"] == reference["chain_id"]
        assert page["monitor_id"] == page["revision_id"] == row["id"]
        rows.extend(page["results"])
        cursor = page["next_cursor"]
        if not cursor:
            break
    if rows != expected:
        raise AssertionError(f"HTTP row digest {digest(rows)} differs from oracle {digest(expected)}")
    spans = http(route + "/coverage?limit=200")
    position = reference["first"]
    for span in spans:
        through = span["through_block"]
        assert span["from_block"] == position <= through <= reference["last"]
        offset = through - reference["first"]
        assert span["block_hash"] == reference["anchors"][offset] and span["parent_hash"] == parents[offset]
        assert span["generation"] == 0 and re.fullmatch(r"0x[0-9a-f]{64}", span["commit_id"])
        position = through + 1
    assert position == reference["last"] + 1 and not http(route + "/exceptions")["items"]
    return spans, rows


def run(binary, dataset, archive, reference, expected, parents, output_dir, server_rpc):
    chain, rpc_url, contract = DATASETS[dataset]
    if server_rpc in BASE_ENDPOINTS:
        rpc_url = BASE_ENDPOINTS[server_rpc]
    with ExitStack() as stack:
        storage, _ = stack.enter_context(database("postgres"))
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
        port = local_port()
        api = f"http://127.0.0.1:{port}"
        env = dict(PATH=os.environ["PATH"], HOME=directory, STORAGE_URL=storage,
                   HTTP_LISTEN=f"127.0.0.1:{port}", RUST_LOG="warn", SQD_ARCHIVE=str(archive).lower(),
                   POLL_INTERVAL_MS="1000")
        proc = subprocess.Popen([binary], cwd=directory, env=env, stdout=log, stderr=log)
        def stop():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        stack.callback(stop)

        def ready():
            if proc.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read())
            try:
                return http(api + "/readyz")
            except URLError:
                return False
        until(ready, 30, "management listener")
        http(api + "/chains", dict(rpc_url=rpc_url))
        started = time.monotonic()
        row = http(api + "/monitors", dict(chain_id=chain, address=contract, signature=SIGNATURE,
                                           start_block=reference["first"], end_block=reference["last"]))
        route = f"{api}/monitors/{row['id']}"
        try:
            until(lambda: http(route)["completed"], 180, "publishing pinned finalized range")
        except TimeoutError:
            log.seek(0)
            raise RuntimeError(f"{http(api + '/status')}\n{log.read()}") from None
        elapsed = round(time.monotonic() - started, 3)
        latest = http(route)
        assert latest["cursor"] == reference["last"] and latest["cursor_hash"] == reference["anchors"][-1]
        spans, rows = verify_results(route, row, reference, expected, parents)
        counts = {}
        for line in http(api + "/metrics").splitlines():
            if line.startswith("parseon_rpc_operations_total{"):
                labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
                if labels["chain_id"] == str(chain) and labels["operation"] == "logs":
                    counts[labels["strategy"] + ":" + labels["outcome"]] = int(line.split()[-1])
        stop()
        log.seek(0)
        fallback_count = log.read().count("SQD coverage or parity check failed")
        if not archive and (any(k.startswith("sqd:") for k in counts) or counts.get("range:success", 0) < 1):
            raise AssertionError(f"missing direct RPC range coverage: {counts}")
        verified_archive = archive and counts.get("sqd:success", 0) > 0 and not fallback_count
        mode = "sqd" if verified_archive else "sqd-fallback" if archive else "rpc"
        raw_file = None
        if output_dir:
            output_dir.mkdir(parents=True, exist_ok=True)
            raw_file = f"archive-server-{dataset.split('-')[0]}-{mode}.jsonl.gz"
            content = "".join(json.dumps(record, sort_keys=True, separators=(",",":")) + "\n" for record in rows)
            (output_dir / raw_file).write_bytes(gzip.compress(content.encode(), mtime=0))
        return dict(chain_id=chain, dataset=dataset, source={"sqd":"sqd+rpc", "sqd-fallback":"archive-request-with-rpc-fallback", "rpc":"json-rpc"}[mode],
                    raw_file=raw_file, rpc_endpoint=rpc_url, receipt_oracle=DATASETS[dataset][1],
                    timestamp=datetime.now(timezone.utc).isoformat(), seconds=elapsed,
                    first=reference["first"], last=reference["last"], results=len(expected),
                    receipt_digest=reference["digest"], http_digest=digest(expected), coverage=spans,
                    log_operations=counts, archive_fallbacks=fallback_count)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="PostgreSQL release binary built without the webhook feature")
    parser.add_argument("--dataset", choices=DATASETS)
    parser.add_argument("--reference", type=Path, help="Pinned archive_trial.py JSON for the selected dataset")
    parser.add_argument("--mode", choices=["rpc", "archive", "both"], default="both")
    parser.add_argument("--raw-output-dir", type=Path, help="Store complete observed HTTP result rows as compressed JSON Lines")
    parser.add_argument("--server-rpc", choices=["publicnode", *BASE_ENDPOINTS],
                        help="Registration endpoint. Defaults to PublicNode on Ethereum and Tenderly on Base.")
    args = parser.parse_args()
    if args.reference and not args.dataset:
        parser.error("--reference requires --dataset")
    if args.server_rpc in BASE_ENDPOINTS and args.dataset != "base-mainnet":
        parser.error("this --server-rpc endpoint requires --dataset base-mainnet")
    binary = args.binary.resolve(strict=True)
    with binary.open("rb") as stream:
        binary_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    for dataset in ([args.dataset] if args.dataset else DATASETS):
        path = args.reference or (MEASUREMENTS / ("archive-" + dataset.split("-")[0] + ".json"))
        reference = json.loads(path.read_text())
        if reference["dataset"] != dataset or reference["chain_id"] != DATASETS[dataset][0]:
            parser.error("reference chain or dataset does not match")
        expected, parents = independent_sample(dataset, reference)
        modes = {"rpc": (False,), "archive": (True,), "both": (False, True)}
        for archive in modes[args.mode]:
            endpoint = args.server_rpc or ("base-tenderly" if dataset == "base-mainnet" else "publicnode")
            measurement = run(binary, dataset, archive, reference, expected, parents, args.raw_output_dir, endpoint)
            print(json.dumps(dict(binary_sha256=binary_hash, **measurement), sort_keys=True), flush=True)
            if archive and measurement["source"] != "sqd+rpc":
                raise RuntimeError("RPC fallback supplied verified rows; this attempt did not pass the archive-source gate")

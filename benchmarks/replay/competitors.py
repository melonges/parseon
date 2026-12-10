"""Cold-process event-to-PostgreSQL comparison against two pinned indexers."""

import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, Corpus, identity
from run import database, replay_server, http
from urllib.error import URLError

FIXTURES = Path(__file__).parent / "competitors"


def local_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


def sql(url, statement, *, required=True):
    result = subprocess.run(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", url, "-c", statement],
                            capture_output=True, text=True, check=False)
    if required and result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout.strip()


def stop_group(proc):
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()


def digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def trial(indexer, tuned, executable, dependencies, repeat):
    corpus = Corpus(5000, 100)
    corpus.tip_distance = 30
    expected = corpus.expected_rows()
    with ExitStack() as stack:
        url, _ = stack.enter_context(database("postgres"))
        source, counters, methods, *_ = stack.enter_context(replay_server(corpus, False))
        temporary = stack.enter_context(tempfile.TemporaryDirectory())
        app = Path(temporary) / "app"
        if indexer == "parseon":
            app.mkdir()
        else:
            shutil.copytree(FIXTURES / indexer, app, ignore=shutil.ignore_patterns("node_modules"))
        env = {**{k: os.environ[k] for k in ("PATH", "HOME") if k in os.environ},
               "DATABASE_URL": url, "REPLAY_RPC": source}
        tx_hash = "tx_hash"
        value = "value"
        if indexer == "parseon":
            port = local_port()
            env.update(STORAGE_URL=url, HTTP_LISTEN=f"127.0.0.1:{port}")
            if tuned:
                env.update(DEFAULT_BATCH_SIZE="1000", POLL_INTERVAL_MS="100")
            api = "http://" + env["HTTP_LISTEN"]
            command = [executable]
            tx_hash = "'0x'||encode(tx_hash, 'hex') AS tx_hash"
            value = "p2 AS value"
            parties = "'0x'||encode(p0, 'hex') AS sender, '0x'||encode(p1, 'hex') AS recipient"
        elif indexer == "rindexer":
            config = app / "rindexer.yaml"
            text = config.read_text()
            if tuned:
                text = text.replace("    rpc:", '    max_block_range: "1000"\n    block_poll_frequency: rapid\n    rpc:')
            config.write_text(text + "\nglobal:\n  health_port: " + local_port() + "\n")
            (app / ".env").write_text(f"DATABASE_URL={url}\nREPLAY_RPC={source}\n")
            command = [executable, "start", "--yes", "indexer"]
            table = "replay_token.transfer"
            parties = '"from" AS sender, "to" AS recipient'
        else:
            (app / "node_modules").symlink_to(dependencies)
            env.update(PONDER_TELEMETRY_DISABLED="1", REPLAY_TUNED=str(int(tuned)))
            command = [executable, "start", "--schema", "replay", "--hostname", "127.0.0.1", "--port", local_port()]
            table = "replay.transfer"
            parties = "sender, recipient"
        if sql(url, "SHOW fsync") != "on" or sql(url, "SHOW synchronous_commit") != "on":
            raise RuntimeError("comparison requires durable PostgreSQL commits")
        log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
        started_at = datetime.now(timezone.utc).isoformat()
        started = time.monotonic_ns()
        process = subprocess.Popen(command, cwd=app, env=env, stdout=log, stderr=log, start_new_session=True)
        stack.callback(stop_group, process)
        if indexer == "parseon":
            while time.monotonic_ns() - started < 30_000_000_000:
                if process.poll() is not None:
                    log.seek(0)
                    raise RuntimeError(log.read()[-10000:])
                try:
                    http(api + "/readyz")
                    break
                except URLError:
                    time.sleep(0.01)
            http(api + "/chains", {"rpc_url": source})
            monitor = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=ADDRESS, signature=SIGNATURE,
                          start_block=1, end_block=5000))
            table = f"monitor_{int(monitor['id'])}_results"
        while time.monotonic_ns() - started < 60_000_000_000:
            counts = sql(url, f"SELECT count(*), max(block_number) FROM {table}", required=False)
            if counts == "50|5000":
                break
            if process.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read()[-10000:])
            time.sleep(0.01)
        else:
            log.seek(0)
            raise TimeoutError(log.read()[-10000:])
        seconds = round((time.monotonic_ns() - started) / 1e9, 4)
        data = sql(url, f"""SELECT json_agg(row_to_json(result)) FROM (
            SELECT block_number, {tx_hash}, log_index, {parties}, {value} FROM {table}
            ORDER BY block_number DESC, log_index::numeric DESC) result""")
        rows = [dict(kind="event", block_number=int(r["block_number"]), tx_hash=r["tx_hash"].lower(),
                     log_index=int(r["log_index"]), params={"from": r["sender"].lower(),
                     "to": r["recipient"].lower(), "value": str(r["value"])}) for r in json.loads(data)]
        if rows != expected:
            raise AssertionError(f"normalized digest differs: {digest(rows)} vs {digest(expected)}; first={rows[:1]}")
        return dict(version=1, indexer=indexer, indexer_version={"ponder": "0.16.10", "rindexer": "1.2.1", "parseon": "0.8.0-unreleased"}[indexer],
                    configuration="tuned" if tuned else "default", repeat=repeat, rows=len(rows), heights=5000,
                    stride=100, latest=5030, finalized=5000, end_hash=identity("block", 5000),
                    started_at=started_at, seconds=seconds, digest=digest(rows), rpc_methods=dict(methods), **counters)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--indexer", choices=["rindexer", "ponder", "parseon"], required=True)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--ponder-node-modules", type=Path)
    parser.add_argument("--repeats", type=int, default=5)
    opts = parser.parse_args()
    if opts.indexer == "ponder" and not opts.ponder_node_modules:
        parser.error("--ponder-node-modules required for Ponder")
    executable = opts.executable.resolve(strict=True)
    with executable.open("rb") as stream:
        executable_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    dependencies = opts.ponder_node_modules.resolve(strict=True) if opts.ponder_node_modules else None
    for repeat in range(1, opts.repeats + 1):
        for tuned in [False, True]:
            result = trial(opts.indexer, tuned, executable, dependencies, repeat)
            print(json.dumps(dict(executable_sha256=executable_hash, **result), sort_keys=True), flush=True)

"""Run an isolated end-to-end Parseon benchmark. Requires Python 3 and Docker."""

import argparse
from collections import Counter
from contextlib import contextmanager, ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, Corpus, identity


def binary_digest(binary):
    with Path(binary).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def until(check, timeout, description):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.05)
    raise TimeoutError(description)


@contextmanager
def database(adapter):
    if adapter == "postgres":
        port = 5432
        args = ["-e", "POSTGRES_PASSWORD=replay", "postgres:16"]
    else:
        port = 27017
        args = ["mongo:8", "--replSet", "rs0", "--bind_ip_all"]
    container = docker("run", "-d", "--rm", "-p", f"127.0.0.1::{port}", *args)
    try:
        mapped = docker("port", container, str(port)).split(":")[-1]
        def ready(*command):
            return subprocess.run(["docker", "exec", container, *command],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
        if adapter == "postgres":
            until(lambda: ready("pg_isready", "-h", "127.0.0.1", "-U", "postgres"), 90, "PostgreSQL startup")
            url = f"postgresql://postgres:replay@127.0.0.1:{mapped}/postgres"
        else:
            shell = ["mongosh", "--quiet", "--eval"]
            until(lambda: ready(*shell, "db.adminCommand({ping:1})"), 90, "MongoDB startup")
            docker("exec", container, *shell, "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]})")
            until(lambda: ready(*shell, "quit(db.hello().isWritablePrimary ? 0 : 1)"), 90, "MongoDB election")
            url = f"mongodb://127.0.0.1:{mapped}/?replicaSet=rs0&directConnection=true"
        yield url, container
    finally:
        docker("rm", "-f", "-v", container)


def restored_environment(env, adapter, container):
    if adapter == "postgres":
        docker("exec", container, "createdb", "-U", "postgres", "replay_restored")
        source = ["pg_dump", "-Fc", "-U", "postgres", "postgres"]
        restore = ["pg_restore", "-U", "postgres", "--exit-on-error", "-d", "replay_restored"]
        restored = dict(env, STORAGE_URL=env["STORAGE_URL"].rsplit("/", 1)[0] + "/replay_restored")
    else:
        source = ["mongodump", "--db=parseon", "--archive", "--quiet"]
        restore = ["mongorestore", "--archive", "--nsFrom=parseon.*", "--nsTo=replay_restored.*", "--stopOnError", "--quiet"]
        restored = dict(env, STORAGE_DATABASE="replay_restored")
    with tempfile.TemporaryFile() as backup:
        subprocess.run(["docker", "exec", container, *source], stdout=backup, check=True)
        backup.seek(0)
        subprocess.run(["docker", "exec", "-i", container, *restore], stdin=backup, check=True)
    return restored


@contextmanager
def replay_server(corpus, test_redrive, receiver=None, after_webhook_response=None, *, port=0):
    counters = Counter()
    methods = Counter()
    deliveries = []
    rejected = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            payload = json.loads(raw)
            status = 200
            if self.path == "/webhook":
                with lock:
                    counters.update(webhook_bytes=len(raw), webhook_attempts=1)
                if payload["version"] == 2:
                    stamp = self.headers.get("x-parseon-timestamp", "")
                    signature = hmac.new(b"replay-secret", stamp.encode() + b"." + raw, "sha256").hexdigest()
                    if not hmac.compare_digest(signature, self.headers.get("x-parseon-signature", "")):
                        status = 401
                if receiver and status == 200:
                    status = receiver(payload)
                    if status == 0:
                        self.close_connection = True
                        return
                with lock:
                    if test_redrive and not rejected and status == 200:
                        rejected.append(payload)
                        status = 422
                    elif status == 200:
                        deliveries.append(payload)
                reply = b"{}"
            else:
                def respond(call):
                    try:
                        result = corpus.rpc(call["method"], call.get("params", []))
                        return dict(jsonrpc="2.0", id=call["id"], result=result)
                    except (ValueError, KeyError) as error:
                        return dict(jsonrpc="2.0", id=call["id"], error=dict(code=-32602, message=str(error)))
                calls = payload if isinstance(payload, list) else [payload]
                results = [respond(call) for call in calls]
                reply = json.dumps(results if isinstance(payload, list) else results[0]).encode()
                with lock:
                    methods.update(call["method"] for call in calls)
                    counters.update(requests=1, request_bytes=len(raw), response_bytes=len(reply))
            self.send_response(status)
            if status != 204:
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            try:
                if status != 204:
                    self.wfile.write(reply)
                if self.path == "/webhook" and after_webhook_response:
                    self.wfile.flush()
                    after_webhook_response(payload, status)
            except (BrokenPipeError, ConnectionResetError):
                return

    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", counters, methods, deliveries, rejected
        finally:
            server.shutdown()
            thread.join()


def http(url, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    request = Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=10) as response:
            if "json" in response.headers.get("Content-Type",""):
                return json.load(response)
            return response.read().decode()
    except HTTPError as error:
        raise RuntimeError(f"{request.get_method()} {url}: {error.code} {error.read().decode()}") from error


def verified_coverage(route, head):
    spans = []
    after = 0
    while after < head:
        page = http(f"{route}/coverage?limit=200&after_block={after}")
        if not page:
            raise AssertionError(f"uncovered suffix after height {after}")
        for span in page:
            end = span["through_block"]
            if (span["from_block"] != after + 1 or end > head or end <= after
                    or span["block_hash"] != identity("block", end)
                    or span["parent_hash"] != identity("block", end - 1)):
                raise AssertionError(f"inconsistent committed coverage {span}")
            after = end
        spans.extend(page)
    return spans


def database_sample(adapter, container):
    if adapter == "postgres":
        sizes = docker("exec", container, "psql", "-XAtq", "-U", "postgres", "-c",
                       "SELECT pg_database_size(current_database()),pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')")
        storage, wal = map(int, sizes.split("|"))
    else:
        storage = int(docker("exec", container, "mongosh", "--quiet", "parseon", "--eval",
                             "const s=db.stats(); print(s.storageSize+s.indexSize)"))
        wal = None
    cpu = docker("exec", container, "cat", "/sys/fs/cgroup/cpu.stat")
    cpu_us = int(next(line.split()[1] for line in cpu.splitlines() if line.startswith("usage_usec")))
    return storage, wal, cpu_us


def process_sample(pid):
    ticks = os.sysconf("SC_CLK_TCK")
    fields = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()
    rss = re.search(r"^VmHWM:\s+(\d+) kB", Path(f"/proc/{pid}/status").read_text(), re.M)
    return (int(fields[11]) + int(fields[12])) / ticks, int(rss.group(1))


def benchmark(args):
    corpus = Corpus(args.heights, args.stride, args.matches_per_block)
    expected = corpus.expected_rows()
    with ExitStack() as stack:
        storage, container = stack.enter_context(database(args.storage))
        source, counters, methods, deliveries, rejected = stack.enter_context(replay_server(corpus, args.test_redrive))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            listen = f"127.0.0.1:{sock.getsockname()[1]}"
        api = f"http://{listen}"
        binary = Path(args.binary).resolve(strict=True)
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
        env = {**{k: os.environ[k] for k in ("PATH", "HOME") if k in os.environ},
               "STORAGE_URL": storage, "WEBHOOK_URL": source + "/webhook", "WEBHOOK_SECRET":"replay-secret", "HTTP_LISTEN": listen,
               "RUST_LOG": "warn"}
        if args.batch_size:
            env["DEFAULT_BATCH_SIZE"] = str(args.batch_size)
        if args.poll_ms:
            env["POLL_INTERVAL_MS"] = str(args.poll_ms)
        launched = time.monotonic()
        proc = subprocess.Popen([binary], env=env, cwd=directory, stdout=log, stderr=log)
        def stop():
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        stack.callback(stop)
        def alive():
            if proc.poll() is not None:
                log.seek(0)
                raise RuntimeError(f"server exited: {log.read()}")
            try:
                return http(api + "/healthz")
            except URLError:
                return False
        until(alive, 60, "HTTP startup")
        before_storage, before_wal, before_db_cpu = database_sample(args.storage, container)
        before_cpu, _ = process_sample(proc.pid)
        http(api + "/chains", {"rpc_url": source})
        started = time.monotonic()
        monitor = http(api + "/monitors", dict(chain_id=CHAIN_ID, address=ADDRESS,
                                                signature=SIGNATURE, start_block=1, end_block=corpus.head))
        route = f"{api}/monitors/{monitor['id']}"
        def complete():
            row = http(route)
            return row["cursor"] == corpus.head and row["completed"]
        try:
            until(complete, args.timeout, "waiting for finalized cursor")
        except TimeoutError as error:
            raise TimeoutError(f"{error}, status={http(api + '/status')}") from error
        finished = time.monotonic()
        elapsed = finished - started
        process_cpu, peak_rss = process_sample(proc.pid)
        storage_bytes, wal, database_cpu = database_sample(args.storage, container)
        rows = []
        cursor = None
        first = http(f"{route}/results?limit={args.page_size}")
        if isinstance(first, list):
            rows.extend(first)
            while len(rows) < len(expected) + 1 and len(rows) >= args.page_size:
                page = http(f"{route}/results?limit=200&offset={len(rows)}")
                rows.extend(page)
                if len(page) < 200:
                    break
        else:
            spans = verified_coverage(route, corpus.head)
            watermark = first["watermark"]
            if watermark["height"] != corpus.head or watermark["hash"] != identity("block", corpus.head):
                raise AssertionError(f"unverified watermark {watermark}")
            page = first
            while True:
                for row in page["results"]:
                    if row["block_hash"] != identity("block",row["block_number"]) or row["transaction_index"] != 0 or row["emitter"] != ADDRESS:
                        raise AssertionError("incorrect stored EVM identity")
                    rows.append({k: row[k] for k in ("kind","block_number","tx_hash","log_index","params")})
                token = page["next_cursor"]
                if not token:
                    break
                if token == cursor or len(rows) > len(expected):
                    raise AssertionError("pagination did not advance")
                cursor = token
                page = http(f"{route}/results?limit={args.page_size}&cursor={cursor}")
                if page["watermark"] != watermark:
                    raise AssertionError("watermark changed during pagination")
            matching = http(f"{route}/results?field=value&op=eq&value={args.stride}&from_block=1&to_block={corpus.head}&limit=50")
            if len(matching["results"]) != min(50, args.matches_per_block) * int(args.stride <= corpus.head):
                raise AssertionError("typed result filter mismatch")
        if rows != expected:
            raise AssertionError(f"unexpected result rows. expected={expected[:3]} actual={rows[:3]} "
                                 f"counts={len(expected)},{len(rows)}")
        metrics = http(api + "/metrics")
        commits = re.findall(r'^parseon_storage_commit_duration_seconds_count\{[^}]*outcome="success"[^}]*\} (\d+)', metrics, re.M)
        if len(commits) != 1:
            raise AssertionError("missing successful storage transaction metric")
        if args.test_redrive:
            dead = until(lambda: http(api + "/deliveries/dead"), 30, "waiting for blocked subscription")[0]
            status = http(api + "/deliveries")
            if dead["http_status"] != 422 or status["blocked_subscriptions"] != 1 or not status["oldest_enqueued_at"] or status["pending_deliveries"] != len(corpus.by_block):
                raise AssertionError(f"incorrect dead-letter status: {status}, {dead}")
            if not re.search(r"^parseon_webhook_oldest_pending_timestamp_seconds [1-9]\d*$",
                             http(api + "/metrics"), re.M):
                raise AssertionError("pending delivery timestamp metric is missing")
            pre_monitor = http(route)
            pre_page = http(f"{route}/results?limit=7")
            stop()
            if args.restore:
                env = restored_environment(env, args.storage, container)
            proc = subprocess.Popen([binary], env=env, cwd=directory, stdout=log, stderr=log)
            until(alive, 60, "server restart")
            if http(route) != pre_monitor or http(f"{route}/results?limit=7") != pre_page:
                raise AssertionError("restore changed monitor definition, cursor, or result page")
            if verified_coverage(route, corpus.head) != spans:
                raise AssertionError("restore changed committed coverage")
            if http(api + "/deliveries/dead") != [dead]:
                raise AssertionError("dead letter did not survive restart")
            http(f"{api}/deliveries/{dead['subscription']}/{dead['sequence']}/redrive", {})
        if args.webhook:
            until(lambda: sum(len(batch["results"]) for batch in deliveries) >= len(expected) or not expected,
                  30, "waiting for webhook acknowledgements")
            if args.test_redrive:
                until(lambda: http(api + "/deliveries")["pending_deliveries"] == 0, 10, "draining acknowledgements")
                if http(api + "/deliveries") != dict(pending_deliveries=0, pending_bytes=0, blocked_subscriptions=0, oldest_enqueued_at=None):
                    raise AssertionError("acknowledged queue still reports outstanding work")
                if "parseon_webhook_oldest_pending_timestamp_seconds 0\n" not in http(api + "/metrics"):
                    raise AssertionError("empty queue did not clear the pending delivery timestamp")
                if rejected[0] != deliveries[0] or [d["sequence"] for d in deliveries] != list(range(1, len(deliveries)+1)):
                    raise AssertionError("redrive changed delivery identity or subscription order")
            delivered = [dict(kind=result["kind"], tx_hash=result["tx_hash"], log_index=result["log_index"],
                              block_number=batch["block_number"], params=result["params"])
                         for batch in deliveries for result in batch["results"]]
            if sorted(delivered, key=lambda r: (r["block_number"], r["log_index"]), reverse=True) != expected:
                raise AssertionError("webhook payload mismatch")
        return dict(version=1, storage=args.storage, heights=args.heights, stride=args.stride,
                    rows=len(rows), matches_per_block=args.matches_per_block, genesis=identity("block", 0), end_hash=identity("block", corpus.head),
                    digest=hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                    binary_sha256=binary_digest(binary), batch_size=args.batch_size,
                    poll_ms=args.poll_ms, process_to_publication_seconds=round(finished-launched,4), seconds=round(elapsed, 4), heights_per_second=round(args.heights/elapsed, 2),
                    indexing_transactions=int(commits[0]), rpc_methods=dict(methods), **counters,
                    indexer_cpu_seconds=round(process_cpu-before_cpu, 3), indexer_peak_rss_kib=peak_rss,
                    db_cpu_seconds=round((database_cpu-before_db_cpu)/1e6, 3),
                    db_growth_bytes=storage_bytes-before_storage,
                    db_wal_bytes=(wal-before_wal if wal is not None else None),
                    acknowledged_matches=sum(len(batch["results"]) for batch in deliveries),
                    acknowledged_batches=len(deliveries))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/release/parseon")
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    parser.add_argument("--heights", type=int, default=100_000)
    parser.add_argument("--stride", type=int, default=1000)
    parser.add_argument("--matches-per-block", type=int, default=1)
    parser.add_argument("--page-size", type=int, default=7, choices=range(1,201), metavar="1..200")
    parser.add_argument("--batch-size", type=int)
    parser.add_argument("--poll-ms", type=int)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--webhook", action="store_true", help="Require all expected webhook results")
    parser.add_argument("--test-redrive", action="store_true", help="Reject the first webhook, restart, and redrive it")
    parser.add_argument("--restore", action="store_true", help="Restore into a second database before redrive")
    options = parser.parse_args()
    if options.restore and not options.test_redrive:
        parser.error("--restore requires --test-redrive")
    if options.test_redrive and (not options.webhook or options.stride > options.heights):
        parser.error("--test-redrive requires --webhook and at least one match")
    if min(options.heights, options.stride, options.timeout, options.matches_per_block) <= 0:
        parser.error("heights, stride and timeout must be positive")
    print(json.dumps(benchmark(options), sort_keys=True))

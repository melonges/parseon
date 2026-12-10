"""Drop one successful publication commit reply from a disposable PostgreSQL or MongoDB server."""

import argparse
import hashlib
from contextlib import ExitStack, contextmanager, suppress
import json
from pathlib import Path
import socket
import socketserver
import struct
import threading
from urllib.parse import urlsplit

from corpus import CHAIN_ID, SIGNATURE, Corpus
from failover import monitor, process
from run import database, docker, http, replay_server, until, verified_coverage


# Keccak-256 of chain 31337, span [1,1], its corpus block hash, monitor 1 and generation 0.
FIRST_COMMIT = "0xff038389643238857a75017e8a2000ffb731fa5c0cb0083e68f1685f84b1b2ec"


def exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise EOFError
    return data


class Fault:
    def __init__(self):
        self.armed = threading.Event()
        self.dropped = threading.Event()
        self.lock = threading.Lock()
        self.mongo_transactions = set()
        self.reconciled = threading.Event()

    def drop_once(self):
        with self.lock:
            if self.dropped.is_set() or not self.armed.is_set():
                return False
            self.dropped.set()
            return True


def mongo_transaction(message):
    # Extract the fixture driver's standard BSON logical session and 64-bit transaction number.
    lsid = message.find(b"\x03lsid\0")
    txn = message.find(b"\x12txnNumber\0")
    if min(lsid, txn) < 0:
        return None
    start = lsid + len(b"\x03lsid\0")
    size, = struct.unpack_from("<i", message, start)
    txn += len(b"\x12txnNumber\0")
    return message[start:start + size], message[txn:txn + 8]


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        upstream = socket.create_connection(self.server.upstream)
        client = self.request
        for peer in (client, upstream):
            peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        fault = self.server.fault
        pending = set()
        pg_publication = False

        def forward(reader, writer, upstream_bound):
            nonlocal pg_publication
            try:
                with reader.makefile("rb") as stream:
                    if upstream_bound and self.server.adapter == "postgres":
                        length = exact(stream, 4)
                        writer.sendall(length + exact(stream, struct.unpack(">I", length)[0] - 4))
                    while True:
                        if self.server.adapter == "postgres":
                            head = exact(stream, 5)
                            payload = exact(stream, struct.unpack(">I", head[1:])[0] - 4)
                            if upstream_bound and fault.armed.is_set():
                                if head[:1] in (b"P", b"Q") and b"INSERT INTO monitor_coverage" in payload:
                                    pg_publication = True
                                if fault.dropped.is_set() and b"FROM monitor_coverage WHERE commit_id" in payload:
                                    fault.reconciled.set()
                            elif not upstream_bound and head[:1] == b"C" and payload == b"COMMIT\0":
                                if pg_publication and fault.drop_once():
                                    return
                                pg_publication = False
                        else:
                            head = exact(stream, 16)
                            size, request_id, reply_to, opcode = struct.unpack("<iiii", head)
                            payload = exact(stream, size - 16)
                            if opcode == 2013 and fault.armed.is_set():
                                if upstream_bound:
                                    transaction = mongo_transaction(payload)
                                    with fault.lock:
                                        if transaction and b"\x02insert\0" in payload and b"monitor_coverage\0" in payload:
                                            fault.mongo_transactions.add(transaction)
                                        if transaction in fault.mongo_transactions and b"commitTransaction\0" in payload:
                                            pending.add(request_id)
                                            if fault.dropped.is_set():
                                                fault.reconciled.set()
                                elif reply_to in pending:
                                    pending.remove(reply_to)
                                    if b"\x01ok\0" + struct.pack("<d", 1.0) in payload and fault.drop_once():
                                        return
                        writer.sendall(head + payload)
            except (EOFError, OSError):
                pass
            finally:
                for peer in (client, upstream):
                    with suppress(OSError):
                        peer.shutdown(socket.SHUT_RDWR)

        sending = threading.Thread(target=forward, args=(client, upstream, True), daemon=True)
        sending.start()
        forward(upstream, client, False)
        sending.join()
        upstream.close()


@contextmanager
def connection(adapter, database_url):
    upstream = urlsplit(database_url)
    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Relay) as relay:
        relay.daemon_threads = True
        relay.upstream = upstream.hostname, upstream.port
        relay.adapter = adapter
        relay.fault = Fault()
        proxy_url = database_url.replace(f":{upstream.port}/", f":{relay.server_address[1]}/")
        if adapter == "postgres":
            proxy_url += "?sslmode=disable"
        thread = threading.Thread(target=relay.serve_forever)
        thread.start()
        try:
            yield proxy_url, relay.fault
        finally:
            relay.shutdown()
            thread.join()


def stored_first_commit(adapter, container):
    if adapter == "postgres":
        sql = """SELECT '0x'||encode(m.last_commit_id,'hex'), '0x'||encode(c.commit_id,'hex'),
                        (SELECT count(*) FROM monitor_1_results)
                 FROM monitors m JOIN monitor_coverage c ON c.monitor_id=m.id
                 WHERE m.id=1 AND m.cursor=1 AND c.from_block=1 AND c.through_block=1"""
        answer = docker("exec", container, "psql", "-XAtq", "-U", "postgres", "-c", sql)
    else:
        script = """const m=db.monitors.findOne({id:1,cursor:1});
                    const c=db.monitor_coverage.findOne({monitor_id:1,from_block:1,through_block:1});
                    print([m.last_commit_id,c.commit_id,db.results.countDocuments({monitor_id:1})].join('|'));"""
        answer = docker("exec", container, "mongosh", "--quiet", "parseon", "--eval", script)
    assert answer == f"{FIRST_COMMIT}|{FIRST_COMMIT}|1", answer


def run(binary, adapter):
    corpus = Corpus(4, 1)
    corpus.head = 0
    with ExitStack() as stack:
        storage, container = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False))
        proxy_url, fault = stack.enter_context(connection(adapter, storage))
        api, _ = process(stack, binary, proxy_url, source)
        http(api + "/chains", dict(rpc_url=source))
        route = monitor(api, SIGNATURE, end_block=4)
        assert route.endswith("/monitors/1")
        fault.armed.set()
        corpus.head = 1
        assert fault.dropped.wait(15), "publication commit acknowledgement did not reach relay"
        stored_first_commit(adapter, container)
        until(lambda: http(route)["cursor"] == 1, 15, "first durable cursor")
        assert fault.reconciled.wait(15), "publisher did not resolve the missing commit acknowledgement"
        corpus.head = 4
        until(lambda: http(route)["completed"], 15, "publication after lost acknowledgement")
        spans = verified_coverage(route, 4)
        assert spans[0]["commit_id"] == FIRST_COMMIT
        assert len({span["commit_id"] for span in spans}) == len(spans)
        rows = http(route + "/results?limit=200")["results"]
        expected = corpus.expected_rows()
        assert len(rows) == len(expected) == 4
        assert len({(row["tx_hash"], row["log_index"]) for row in rows}) == 4
        assert all(all(row[k] == value for k, value in oracle.items()) for row, oracle in zip(rows, expected))
        with binary.open("rb") as file:
            binary_sha256 = hashlib.file_digest(file, "sha256").hexdigest()
        return dict(storage=adapter, binary_sha256=binary_sha256, dropped_successful_commit_replies=1,
                    reconciliation="coverage_lookup" if adapter == "postgres" else "retry_same_transaction",
                    first_commit_id=FIRST_COMMIT, contiguous_heights=4, unique_rows=4)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve(strict=True), args.storage), sort_keys=True))

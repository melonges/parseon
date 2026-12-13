"""Maintain a local copy of Parseon results using signed, ordered deliveries."""

import argparse
from contextlib import closing
from hashlib import sha256
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sqlite3
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class Receiver:
    def __init__(self, database, api, token=None, page_size=200):
        self.database = database
        self.api = api.rstrip("/")
        self.token = token
        self.page_size = page_size
        with closing(sqlite3.connect(database)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS subscriptions (
                    id TEXT PRIMARY KEY, sequence INTEGER NOT NULL, revision INTEGER
                );
                CREATE TABLE IF NOT EXISTS deliveries (id TEXT PRIMARY KEY, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS exports (
                    subscription TEXT PRIMARY KEY, payload TEXT NOT NULL, cursor TEXT
                );
                CREATE TABLE IF NOT EXISTS results (
                    subscription TEXT, block INTEGER, position TEXT, row TEXT NOT NULL,
                    PRIMARY KEY (subscription, block, position)
                );
                CREATE TABLE IF NOT EXISTS staged (
                    subscription TEXT, block INTEGER, position TEXT, row TEXT NOT NULL,
                    PRIMARY KEY (subscription, block, position)
                );
            """)

    def page(self, item, cursor):
        query = {"publication": "true", "limit": self.page_size}
        if cursor is not None:
            query["cursor"] = cursor
        logical = item["monitor_id"]
        revision = item["revision_id"]
        url = f"{self.api}/monitors/{logical}/revisions/{revision}/results?{urlencode(query)}"
        request = Request(url, headers={"Authorization": f"Bearer {self.token}"} if self.token else {})
        with urlopen(request, timeout=3) as response:
            page = json.load(response)
        if (
            (page["chain_id"], page["monitor_id"], page["revision_id"])
            != (item["chain_id"], logical, revision)
            or page["watermark"] != {
                "height": item["block_number"], "hash": item["block_hash"],
                "generation": item["generation"],
            }
        ):
            raise ValueError("revision export watermark disagrees with delivery")
        return page

    def receive(self, item, max_pages=None):
        """Return True after durable application, or False to retry the same delivery."""
        if item["version"] != 2 or item["operation"] not in {"apply", "revision_changed"}:
            raise ValueError("unsupported delivery")
        subscription, suffix = item["delivery_id"].rsplit("/", 1)
        sequence = item["sequence"]
        if not subscription or sequence < 1 or str(sequence) != suffix:
            raise ValueError("delivery ID disagrees with sequence")
        payload = json.dumps(item, sort_keys=True)
        deadline = time.monotonic() + 6
        pages = 0
        while time.monotonic() < deadline and (max_pages is None or pages < max_pages):
            with closing(sqlite3.connect(self.database, timeout=1)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                prior = db.execute(
                    "SELECT payload FROM deliveries WHERE id=?", (item["delivery_id"],)
                ).fetchone()
                if prior is not None:
                    if prior != (payload,):
                        raise ValueError("a redelivery changed its payload")
                    return True

                previous, active = db.execute(
                    "SELECT sequence, revision FROM subscriptions WHERE id=?", (subscription,)
                ).fetchone() or (0, None)
                if sequence != previous + 1:
                    raise ValueError("delivery sequence has a gap")

                revision = item.get("revision_id", active)
                if item["operation"] == "apply":
                    if active is not None and active != revision:
                        raise ValueError("result revision disagrees with active revision")
                    rows = (
                        dict(row, block_number=item["block_number"], block_hash=item["block_hash"],
                             generation=item["generation"])
                        for row in item["results"]
                    )
                    db.executemany("INSERT INTO results VALUES (?, ?, ?, ?)", records(subscription, rows))
                else:
                    previous_revision = item["previous_revision_id"]
                    if (active is not None and active != previous_revision) or revision == previous_revision:
                        raise ValueError("revision notification disagrees with active revision")
                    if not self.export_page(db, subscription, item, payload):
                        pages += 1
                        continue

                db.execute("INSERT INTO deliveries VALUES (?, ?)", (item["delivery_id"], payload))
                db.execute("""
                    INSERT INTO subscriptions VALUES (?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET sequence=excluded.sequence, revision=excluded.revision
                """, (subscription, sequence, revision))
                return True
        return False

    def export_page(self, db, subscription, item, payload):
        export = db.execute(
            "SELECT payload, cursor FROM exports WHERE subscription=?", (subscription,)
        ).fetchone()
        if export is not None and export[0] != payload:
            raise ValueError("a pending export received a different notification")
        cursor = export[1] if export else None
        page = self.page(item, cursor)
        if any(row["block_number"] > item["block_number"] for row in page["results"]):
            raise ValueError("revision export exceeded the switch boundary")
        db.executemany("INSERT INTO staged VALUES (?, ?, ?, ?)", records(subscription, page["results"]))
        next_cursor = page["next_cursor"]
        if next_cursor is not None:
            if next_cursor == cursor:
                raise ValueError("revision export cursor stopped advancing")
            db.execute("""
                INSERT INTO exports VALUES (?, ?, ?) ON CONFLICT(subscription)
                DO UPDATE SET cursor=excluded.cursor
            """, (subscription, payload, next_cursor))
            return False

        db.execute("DELETE FROM results WHERE subscription=?", (subscription,))
        db.execute("INSERT INTO results SELECT * FROM staged WHERE subscription=?", (subscription,))
        db.execute("DELETE FROM staged WHERE subscription=?", (subscription,))
        db.execute("DELETE FROM exports WHERE subscription=?", (subscription,))
        return True


def records(subscription, rows):
    for row in rows:
        position = json.dumps((row["kind"], row["tx_hash"], row.get("log_index")))
        yield subscription, row["block_number"], position, json.dumps(row, sort_keys=True)


def serve(receiver, listen, secret):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/webhook":
                self.send_error(404)
                return
            try:
                timestamp = self.headers["X-Parseon-Timestamp"]
                length = int(self.headers["Content-Length"])
                if length < 1 or abs(int(timestamp) - time.time()) > 300:
                    raise ValueError("invalid delivery timestamp or length")
                raw = self.rfile.read(length)
                signature = hmac.new(secret, timestamp.encode("ascii") + b"." + raw, sha256).hexdigest()
                if not hmac.compare_digest(signature, self.headers.get("X-Parseon-Signature", "")):
                    self.send_error(401)
                    return
                status = 204 if receiver.receive(json.loads(raw)) else 503
            except (URLError, TimeoutError, sqlite3.Error):
                status = 503
            except (KeyError, TypeError, ValueError):
                status = 400
            self.send_response(status)
            self.end_headers()

    with ThreadingHTTPServer(listen, Handler) as server:
        server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    parser.add_argument("--db", default="receiver.sqlite")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()
    secret = os.environ.get("WEBHOOK_SECRET")
    if not secret:
        parser.error("set WEBHOOK_SECRET to the Parseon webhook secret")
    receiver = Receiver(args.db, args.api, os.environ.get("PARSEON_API_TOKEN"))
    serve(receiver, ("127.0.0.1", args.port), secret.encode())

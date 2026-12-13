"""Upgrade a v0.9 activity monitor and restore its publisher and receiver databases."""

import argparse
from contextlib import ExitStack, closing
import json
from pathlib import Path
import sqlite3
import tempfile
from threading import Event

from corpus import ADDRESS, CHAIN_ID, Corpus, identity
from failover import enable, process
from run import binary_digest, database, http, replay_server, restored_environment, until, verified_coverage
from upgrade import digest, stop


def snapshot(route, height, revision):
    monitor = http(route)
    assert monitor["cursor"] == height and monitor["cursor_hash"] == identity("block", height)
    page = http(route + "/results?limit=200")
    assert page["revision_id"] == revision and page["watermark"]["hash"] == monitor["cursor_hash"]
    assert [row["block_number"] for row in page["results"]] == list(range(height, 0, -1))
    # Activity written by v0.9 has no timestamp. A later API may omit it or report null.
    rows = [{key: value for key, value in row.items() if key != "block_timestamp" or value is not None}
            for row in page["results"]]
    for row in rows:
        assert row["block_hash"] == identity("block", row["block_number"])
        assert row["tx_hash"] == identity("transaction", row["block_number"])
    return dict(result_digest=digest(rows), cursor_hash=monitor["cursor_hash"], rows=len(rows))


def run(old, new, adapter):
    corpus = Corpus(8, 1)
    corpus.head = 4
    allow = Event()
    attempts = []
    with ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        receiver = directory / "receiver.sqlite"
        with closing(sqlite3.connect(receiver)) as db, db:
            db.execute("CREATE TABLE effects(sequence INTEGER PRIMARY KEY, id TEXT UNIQUE, envelope TEXT)")

        def receive(payload):
            sequence = payload["sequence"]
            encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            with closing(sqlite3.connect(receiver)) as db, db:
                # The first failing response follows a durable effect. The restored receiver must deduplicate it.
                if sequence <= 2 or allow.is_set():
                    db.execute("INSERT OR IGNORE INTO effects VALUES(?, ?, ?)",
                               (sequence, payload["delivery_id"], encoded))
                    observed = db.execute("SELECT id, envelope FROM effects WHERE sequence=?", (sequence,)).fetchone()
                    assert observed == (payload["delivery_id"], encoded), "retried envelope changed"
            attempts.append(sequence)
            return 204 if sequence == 1 or allow.is_set() else 503

        storage, container = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False, receive))
        legacy_api, legacy = process(stack, old, storage, source)
        http(legacy_api + "/chains", dict(rpc_url=source))
        monitor = http(legacy_api + "/monitors", dict(chain_id=CHAIN_ID, kind="address_activity",
                       address=ADDRESS, start_block=1))["id"]
        logical = f"/monitors/{monitor}"
        route = legacy_api + logical
        until(lambda: http(route)["cursor"] == 4 and 2 in attempts, 30, "v0.9 data and receiver state")
        enable(route, False)
        revision = http(route + "/rebuild", {})["id"]
        until(lambda: http(f"{legacy_api}/monitors/{revision}")["completed"], 30, "v0.9 shadow revision")
        assert http(f"{route}/revisions/{revision}/publish", {})["published"]
        corpus.head = 6
        enable(route, True)
        until(lambda: http(route)["cursor"] == 6, 30, "v0.9 writes through active revision")
        pending = http(legacy_api + "/deliveries")["pending_deliveries"]
        assert pending == 5
        baseline = snapshot(route, 6, revision)
        historical = http(f"{route}/revisions/{monitor}/results")["results"]
        assert len(historical) == 4
        stop(legacy)

        api, current = process(stack, new, storage, source)
        route = api + logical
        assert snapshot(route, 6, revision) == baseline
        assert http(f"{route}/revisions/{monitor}/results")["results"] == historical
        assert http(api + "/deliveries")["pending_deliveries"] == pending
        stop(current)

        restored = restored_environment(dict(STORAGE_URL=storage), adapter, container)
        receiver_backup = directory / "receiver-restored.sqlite"
        with closing(sqlite3.connect(receiver)) as original, closing(sqlite3.connect(receiver_backup)) as backup:
            original.backup(backup)
            saved = backup.execute("SELECT sequence, id, envelope FROM effects ORDER BY sequence").fetchall()
            assert [row[0] for row in saved] == [1, 2]
        receiver = receiver_backup
        attempts.clear()
        allow.set()
        api, _ = process(stack, new, restored["STORAGE_URL"], source, extra_env=restored)
        route = api + logical
        assert snapshot(route, 6, revision) == baseline
        assert http(f"{route}/revisions/{monitor}/results")["results"] == historical
        until(lambda: http(api + "/deliveries")["pending_deliveries"] == 0, 90, "restore and deduplicate queue")
        assert attempts == [2, 3, 4, 5, 6], attempts

        corpus.head = 8
        until(lambda: http(route)["cursor"] == corpus.head and 8 in attempts, 30, "resumed restored publication")
        until(lambda: http(api + "/deliveries")["pending_deliveries"] == 0, 30, "acknowledge new deliveries")
        assert attempts == list(range(2, 9)), attempts
        verified_coverage(route, corpus.head)
        final = snapshot(route, 8, revision)
        with closing(sqlite3.connect(receiver)) as db:
            effects = db.execute("SELECT sequence, id, envelope FROM effects ORDER BY sequence").fetchall()
        assert effects[:2] == saved and len(effects) == 8
        canonical_effects = []
        for sequence, delivery_id, encoded in effects:
            envelope = json.loads(encoded)
            assert envelope["block_number"] == sequence
            assert envelope["block_hash"] == identity("block", sequence)
            suffix = f"-{CHAIN_ID}-{monitor}/{sequence}"
            assert envelope["delivery_id"] == delivery_id and delivery_id.endswith(suffix)
            canonical_effects.append(dict(envelope, delivery_id=suffix))
        return dict(storage=adapter, old_binary_sha256=binary_digest(old), binary_sha256=binary_digest(new),
                    baseline=baseline, final=final, pending_at_backup=pending,
                    attempted_after_restore=attempts, durable_sequences=[row[0] for row in effects],
                    delivered_digest=digest(canonical_effects), active_revision=revision)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-binary", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.old_binary.resolve(strict=True), args.binary.resolve(strict=True), args.storage),
                     sort_keys=True))

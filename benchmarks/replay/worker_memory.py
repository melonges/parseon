"""Sample a running MongoDB-backed worker at 1 to 10,000 active monitors during a stalled commit."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import threading
import time

from corpus import ADDRESS, CHAIN_ID, SIGNATURE, Corpus
from failover import enable, process
from run import database, docker, http, replay_server, until


SPAN = 100_000


class StalledCorpus(Corpus):
    def __init__(self, head):
        super().__init__(head, head + 1)
        self.entered = threading.Event()
        self.proceed = threading.Event()
        self.first_from = None

    def rpc(self, method, params):
        if method == "eth_getLogs":
            if self.first_from is None:
                self.first_from = int(params[0]["fromBlock"],16)
            self.entered.set()
            if not self.proceed.wait(timeout=30):
                raise TimeoutError("fixture did not release its source")
        return super().rpc(method, params)


def rss_kib(pid):
    fields = Path(f"/proc/{pid}/status").read_text().splitlines()
    return {f.split(":")[0]: int(f.split()[1]) for f in fields
            if f.startswith(("VmRSS:", "VmHWM:"))}


def in_flight_storage(api):
    return sum(int(line.split()[-1]) for line in http(api + "/metrics").splitlines()
               if line.startswith("parseon_in_flight{") and 'stage="storage"' in line)


def measure(binary, count, disjoint, stall):
    head = (count if disjoint else 1) * SPAN + 10
    corpus = StalledCorpus(head)
    with ExitStack() as stack:
        storage, container = stack.enter_context(database("mongodb"))
        source, *_ = stack.enter_context(replay_server(corpus, False))
        api, proc = process(stack, binary, storage, source)
        http(api + "/chains", {"rpc_url": source, "enabled": False})
        record = http(api + "/monitors", {"chain_id": CHAIN_ID, "signature": SIGNATURE,
                      "address": ADDRESS, "start_block": 1, "end_block": SPAN})
        monitor_id = record["id"]
        seed = f"""
            const base = db.monitors.findOne({{id: Long({monitor_id})}});
            delete base._id;
            for (let first=1; first<{count}; first+=500) {{
                const rows = [];
                for (let i=first; i<Math.min(first+500,{count}); i++) {{
                    const offset = {SPAN if disjoint else 0}*i;
                    rows.push({{...base, id: Long({monitor_id}+i), start_block: Long(offset+1),
                               end_block: Long(offset+{SPAN})}});
                }}
                db.monitors.insertMany(rows);
            }}
            if (db.monitors.countDocuments({{enabled:true, completed:false}}) !== {count}) quit(1);
        """
        docker("exec", container, "mongosh", "--quiet", "parseon", "--eval", seed)
        idle = rss_kib(proc.pid)["VmRSS"]
        enable(f"{api}/chains/{CHAIN_ID}", True)
        if not corpus.entered.wait(timeout=60):
            raise TimeoutError("worker never reached event fetch after loading monitors")
        docker("pause", container)
        try:
            corpus.proceed.set()
            until(lambda: in_flight_storage(api), 20, "worker blocked on storage commit")
            initial = rss_kib(proc.pid)
            max_writes = 0
            samples = []
            end = time.monotonic() + stall
            while time.monotonic() < end:
                samples.append(rss_kib(proc.pid)["VmRSS"])
                max_writes = max(max_writes, in_flight_storage(api))
                time.sleep(0.1)
            final = rss_kib(proc.pid)
        finally:
            docker("unpause", container)
        observed = monitor_id + ((corpus.first_from-1)//SPAN if disjoint else 0)
        until(lambda: http(f"{api}/monitors/{observed}")["cursor"], 120, "commit after storage resumed")
        return {"storage":"mongodb", "monitors":count,
                "distribution":"disjoint" if disjoint else "overlapping",
                "heights_per_monitor":SPAN, "stall_seconds":stall, "idle_rss_kib":idle,
                "start_stalled_rss_kib":initial["VmRSS"], "max_stalled_rss_kib":max(samples),
                "end_stalled_rss_kib":final["VmRSS"], "peak_rss_kib":final["VmHWM"],
                "max_in_flight_writes":max_writes}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--counts", type=int, nargs="+", default=[1, 100, 1000, 10000])
    parser.add_argument("--stall-seconds", type=float, default=3)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    if min(args.counts) < 1 or args.stall_seconds < 0.2:
        parser.error("use positive monitor counts and a stall of at least 0.2s")
    with binary.open("rb") as stream:
        binary_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    for count in args.counts:
        for disjoint in ([False, True] if count > 1 else [False]):
            record = measure(binary, count, disjoint, args.stall_seconds)
            print(json.dumps(dict(record, binary_sha256=binary_hash)), flush=True)

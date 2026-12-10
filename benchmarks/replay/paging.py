"""Measure full 200-row keyset traversal as a live worker publishes another block."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import statistics
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

from corpus import ADDRESS, CHAIN_ID, RECIPIENT, SENDER, SIGNATURE, Corpus, identity
from run import binary_digest, database, docker, http, replay_server, until


def seed(adapter, container, n, monitor):
    anchor = identity("block", n)
    if adapter == "postgres":
        sql = f"""
            BEGIN;
            INSERT INTO monitor_{monitor}_results(tx_hash,log_index,block_number,block_hash,transaction_index,generation,source_address,p0,p1,p2)
            SELECT decode(lpad(to_hex(i),64,'0'),'hex'),0,i,sha256(convert_to('parseon-replay-v1/block/' || i,'UTF8')),0,0,
              decode('{ADDRESS[2:]}','hex'),decode('{SENDER[2:]}','hex'),decode('{RECIPIENT[2:]}','hex'),i
              FROM generate_series(1,{n}) i;
            UPDATE monitors SET cursor={n},cursor_hash=decode('{anchor[2:]}','hex') WHERE id={monitor};
            COMMIT;
            ANALYZE monitor_{monitor}_results;
        """
        docker("exec", container, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-c", sql)
    else:
        script = f"""
            const crypto=require("crypto");
            for(let first=1; first<={n}; first+=2000) {{
                const rows=[];
                for(let i=first;i<first+2000 && i<={n};i++) {{
                    const hash="0x"+i.toString(16).padStart(64,"0");
                    rows.push({{ monitor_id:Long({monitor}),chain_id:Long({CHAIN_ID}),kind:"event",
                        block_number:Long(i),block_hash:"0x"+crypto.createHash("sha256").update("parseon-replay-v1/block/"+i).digest("hex"),tx_hash:hash,log_index:Long(0),
                        transaction_index:Long(0),generation:Long(0),source_address:"{ADDRESS}",
                        numeric_keys:{{p2:BinData(0,Buffer.from(hash.slice(2),"hex").toString("base64"))}},
                        params:{{from:"{SENDER}",to:"{RECIPIENT}",value:i.toString()}} }});
                }}
                db.results.insertMany(rows);
            }}
            db.monitors.updateOne({{id:Long({monitor})}},{{$set:{{cursor:Long({n}),cursor_hash:"{anchor}"}}}});
        """
        docker("exec", container, "mongosh", "parseon", "--quiet", "--eval", script)


def run(binary, adapter, n):
    corpus = Corpus(n+1, n+1)
    with ExitStack() as stack:
        storage, container = stack.enter_context(database(adapter))
        source, *_ = stack.enter_context(replay_server(corpus, False))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0))
            listen = f"127.0.0.1:{sock.getsockname()[1]}"
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        log = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
        env = dict(PATH=os.environ["PATH"], HOME=directory, STORAGE_URL=storage, HTTP_LISTEN=listen,
                   POLL_INTERVAL_MS="100", WEBHOOK_URL=source+"/webhook", WEBHOOK_SECRET="replay-secret")
        proc = subprocess.Popen([Path(binary).resolve(strict=True)], env=env, cwd=directory, stdout=log, stderr=log)
        def stop():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                proc.wait(timeout=40)
        stack.callback(stop)
        api = f"http://{listen}"
        def ready():
            if proc.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read())
            try:
                return http(api+"/readyz")
            except URLError:
                return False
        until(ready,60,"server startup")
        http(api+"/chains",dict(rpc_url=source,enabled=False))
        mon = http(api+"/monitors",dict(chain_id=CHAIN_ID,address=ADDRESS,signature=SIGNATURE,start_block=1))
        seed(adapter,container,n,mon["id"])
        route = f"{api}/monitors/{mon['id']}"
        pages = []
        seen = 0
        digest = hashlib.sha256()
        published = False
        cursor = ""
        while True:
            start = time.monotonic()
            page = http(f"{route}/results?limit=200{cursor}")
            pages.append((time.monotonic()-start)*1000)
            if page["watermark"]["height"] != n or page["watermark"]["hash"] != identity("block",n):
                raise AssertionError("snapshot drifted")
            for row in page["results"]:
                i = n - seen
                tx = f"0x{i:064x}"
                if row != dict(kind="event",block_number=i,block_hash=identity("block",i),tx_hash=tx,transaction_index=0,
                               log_index=0,emitter=ADDRESS,generation=0,params={"from":SENDER,"to":RECIPIENT,"value":str(i)}):
                    raise AssertionError(f"mismatch at row {seen}")
                digest.update(json.dumps(row,sort_keys=True,separators=(",",":")).encode())
                seen += 1
            if not published:
                req = Request(f"{api}/chains/{CHAIN_ID}",data=b'{"enabled":true}',method="PATCH",headers={"Content-Type":"application/json"})
                with urlopen(req, timeout=15):
                    pass
                until(lambda: http(route)["cursor"] == n+1,15,"new block publication")
                published = True
            if not page["next_cursor"]:
                break
            cursor = "&cursor=" + page["next_cursor"]
        if seen != n or http(route+"/results?limit=1")["results"][0]["block_number"] != n+1:
            raise AssertionError("wrong pinned or live result count")
        return dict(storage=adapter, binary_sha256=binary_digest(binary),rows=seen,pages=len(pages),digest=digest.hexdigest(),
                    p95_deep_page_ms=round(statistics.quantiles(pages[len(pages)//2:],n=100)[94],3),
                    p50_ms=round(statistics.median(pages),3),max_ms=round(max(pages),3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary",required=True)
    parser.add_argument("--storage",choices=["postgres","mongodb"],required=True)
    parser.add_argument("--rows",type=int,default=1_000_000)
    args = parser.parse_args()
    if args.rows < 1000:
        parser.error("at least 1000 fixture rows are required")
    print(json.dumps(run(args.binary,args.storage,args.rows),sort_keys=True))

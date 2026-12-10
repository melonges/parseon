"""Run backend transaction and cursor-fencing regression tests on a disposable database."""

import argparse
import os
import subprocess

from run import database


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage", choices=["postgres", "mongodb"], required=True)
    adapter = parser.parse_args().storage
    with database(adapter) as (url, _):
        variable, test = ("DATABASE_URL", "fenced_span_commits") if adapter == "postgres" else (
            "MONGODB_TEST_URL", "compose_crud")
        subprocess.run(["cargo", "test", "--locked", "-q", "-p", "parseon-" + adapter, test,
                        "--", "--ignored", "--nocapture"], env=dict(os.environ, **{variable: url}), check=True)

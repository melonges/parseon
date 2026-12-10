"""Measure Linux process peak RSS for two 10,000-monitor scheduler fixtures."""

import json
import os
import subprocess
import time

records = subprocess.check_output(
    ["cargo", "test", "--quiet", "-p", "parseon-core", "--lib", "--no-run", "--message-format=json"],
    text=True,
)
binary = next(item["executable"] for item in map(json.loads, records.splitlines())
              if item.get("executable") and item["target"]["name"] == "parseon_core")
for name in ["ten_thousand_overlapping_ranges_share_one_span",
             "ten_thousand_disjoint_ranges_each_plan_one_span"]:
    start = time.monotonic_ns()
    test = "scheduler::tests::" + name
    pid = os.posix_spawn(binary, [binary, "--exact", test], os.environ)
    _, status, usage = os.wait4(pid, 0)
    if os.waitstatus_to_exitcode(status):
        raise SystemExit(1)
    print(json.dumps({"test": test, "peak_rss_kib": usage.ru_maxrss,
                      "elapsed_ms": round((time.monotonic_ns() - start) / 1e6, 3)}))

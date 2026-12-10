"""Normalize measured resource use and apply an operator-supplied rate card."""

import argparse
import json
from pathlib import Path


def normalize(row, rates, retention_days):
    costs = {}
    resources = {"indexer_cpu_hours": row["indexer_cpu_seconds"] / 3600,
                 "database_cpu_hours": row["db_cpu_seconds"] / 3600,
                 "retained_gb_months": max(0, row["db_growth_bytes"]) / 1e9 * retention_days / 30,
                 "rpc_requests": row["requests"],
                 "rpc_response_gb": row["response_bytes"] / 1e9}
    if row.get("webhook_bytes") is not None:
        resources["webhook_egress_gb"] = row["webhook_bytes"] / 1e9
    if row.get("db_wal_bytes") is not None:
        resources["wal_gb"] = row["db_wal_bytes"] / 1e9
    # Provider invoices can use method-specific units. The rate card supplies verified per-method rates.
    if "rpc_method_prices" in rates:
        if any(price < 0 for price in rates["rpc_method_prices"].values()):
            raise ValueError("RPC method prices must be nonnegative")
        missing = row["rpc_methods"].keys() - rates["rpc_method_prices"].keys()
        if missing:
            raise ValueError(f"missing method prices: {sorted(missing)}")
        costs["rpc_methods"] = sum(n * rates["rpc_method_prices"][method] for method, n in row["rpc_methods"].items())
    for name, price in rates.items():
        if name == "rpc_method_prices":
            continue
        if name not in resources or price < 0:
            raise ValueError(f"unavailable resource or invalid price: {name}")
        if name == "rpc_requests" and "rpc_methods" in costs:
            raise ValueError("use request or method pricing once")
        costs[name] = resources[name] * price
    output = {}
    for dimension, count in (("million_finalized_heights", row["heights"]),
                             ("million_acknowledged_matches", row.get("acknowledged_matches", row["rows"] if row["acknowledged_batches"] else 0))):
        if not count:
            continue
        factor = 1e6 / count
        entry = {"resources": {name: round(n * factor, 6) for name, n in resources.items()}}
        if costs:
            entry["priced_components"] = {name: round(value * factor, 6) for name, value in costs.items()}
            entry["priced_subtotal"] = round(sum(costs.values()) * factor, 6)
        output[dimension] = entry
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("measurement", type=Path)
    parser.add_argument("--rates", type=Path, help="JSON prices per named resource in one currency")
    parser.add_argument("--retention-days", type=float, default=30)
    opts = parser.parse_args()
    if opts.retention_days < 0:
        parser.error("retention must be nonnegative")
    print(json.dumps(normalize(json.loads(opts.measurement.read_text()),
        json.loads(opts.rates.read_text()) if opts.rates else {}, opts.retention_days), indent=2))

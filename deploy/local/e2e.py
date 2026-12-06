#!/usr/bin/env python3
"""Exercise production entrypoints, protocol contracts and funds with disposable local infrastructure."""
import argparse
import collections
import json
import os
import random
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
API = "http://127.0.0.1:18080"
TERMINAL = {"succeeded", "failed", "manual_review"}
SEED = 20261205
FUNDS = 1_000_000


def request(url, tenant="", key="", body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, headers={
        "Content-Type": "application/json", "X-Tenant-ID": tenant, "Idempotency-Key": key,
    })
    try:
        with urllib.request.urlopen(req, timeout=12) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def sql(query):
    return subprocess.check_output(
        ["docker", "compose", "-p", "payout-router-local", "-f", "deploy/local/compose.yaml",
         "exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-c", query],
        text=True, timeout=20,
    ).strip()


def wait_for(check, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except urllib.error.URLError:
            pass
        time.sleep(.25)
    raise TimeoutError("demo did not reach the expected state")


def order(key, scenario, currency="USD", amount=10):
    return {"idempotency_key": key, "amount": amount, "currency": currency,
            "recipient": "simulated", "reference": f"{scenario}:{key}"}


def exercise(chaos):
    token = "e2e_" + uuid.uuid4().hex[:12]
    tenants = [f"{token}_a", f"{token}_b"]
    tenant_sql = ",".join(f"'{tenant}'" for tenant in tenants)
    sql(f"INSERT INTO tenants SELECT unnest(ARRAY[{tenant_sql}]); "
        f"INSERT INTO balances SELECT id,currency,{FUNDS} FROM tenants "
        f"CROSS JOIN (VALUES ('USD'),('COP')) AS c(currency) WHERE id IN ({tenant_sql});")
    wait_for(lambda: urllib.request.urlopen(f"{API}/ready", timeout=2).status == 200, 30)
    rng = random.Random(SEED)
    scenarios = ["ok", "ok", "ok", "ok", "ok", "ok", "failover", "failover-c",
                 "ambiguous", "pending", "reject", "unknown"]
    total = 0
    if not chaos:
        single = order("single", "ambiguous")
        single.pop("idempotency_key")
        status, receipt = request(f"{API}/v1/payouts", tenants[0], "single", single)
        assert status == 202, receipt
        assert request(f"{API}/v1/payouts", tenants[0], "single", single) == (202, receipt)
        status, _ = request(f"{API}/v1/payouts", tenants[0], "single", dict(single, amount=11))
        assert status == 409
        assert request(f"{API}/v1/payouts/{receipt['id']}", tenants[1])[0] == 404
        status, batch = request(f"{API}/v1/payout-batches", tenants[1], "batch", {
            "payouts": [order("b", "failover"), order("c", "failover-c", "COP"), order("d", "reject")],
        })
        assert status == 202, batch
        total = 4
    else:
        for batch_number in range(100):
            tenant = tenants[batch_number % 2]
            currency = ["USD", "COP"][(batch_number // 2) % 2]
            items = [order(f"{batch_number}-{item}", rng.choice(scenarios), currency, rng.randint(1, 50))
                     for item in range(100)]
            status, reply = request(f"{API}/v1/payout-batches", tenant, str(batch_number), {"payouts": items})
            assert status == 202, reply
        total = 10_000

    def settled():
        data = sql(f"SELECT COALESCE(json_agg(p), '[]'::json) FROM "
                   f"(SELECT tenant,id,state,reference FROM payouts WHERE tenant IN ({tenant_sql})) p")
        rows = json.loads(data)
        return rows if len(rows) == total and all(row["state"] in TERMINAL for row in rows) else None

    rows = wait_for(settled, 300)
    counts = collections.Counter(row["state"] for row in rows)
    check_ledger(tenant_sql)

    executions = collections.Counter()
    for index in range(3):
        _, snapshot = request(f"http://127.0.0.1:{18091+index}/audit")
        executions.update((e["tenant"], e["payout_id"]) for e in snapshot["executions"] if e["tenant"] in tenants)
    for row in rows:
        assert executions[row["tenant"], row["id"]] == int(row["state"] == "succeeded"), row
    assert sum(executions.values()) == counts["succeeded"]
    if not chaos:
        assert request(f"{API}/v1/payout-batches/{batch['id']}", tenants[1])[1]["progress"] == {"succeeded": 2, "failed": 1}
        _, view = request(f"{API}/v1/payouts/{receipt['id']}", tenants[0])
        assert len(view["attempts"]) == 1 and len(view["entries"]) == 4
    wait_for(lambda: int(sql(
        f"SELECT count(*) FROM payout_projection projection JOIN payouts p "
        f"ON p.tenant=projection.tenant AND p.id=projection.payout_id "
        f"WHERE p.tenant IN ({tenant_sql}) AND projection.state="
        f"CASE WHEN p.state='manual_review' THEN 'unknown' ELSE p.state END")) == total, 90)
    reconciled = sum(row["state"] == "succeeded" and row["reference"].split(":")[0] in {"pending", "ambiguous"} for row in rows)
    print(f"E2E seed={SEED} accepted={total} states={dict(counts)} reconciled={reconciled} duplicate_executions=0")


def check_ledger(tenants):
    result = sql(f"""
        WITH states AS (
            SELECT tenant,currency,
                sum(amount) FILTER (WHERE state='manual_review') AS held,
                sum(amount) FILTER (WHERE state='succeeded') AS settled
            FROM payouts WHERE tenant IN ({tenants}) GROUP BY tenant,currency
        ), postings AS (
            SELECT tenant,currency,
                sum(amount) FILTER (WHERE account='available') AS delta,
                sum(amount) FILTER (WHERE account='in_transit') AS transit,
                sum(amount) FILTER (WHERE account='paid') AS paid
            FROM ledger_entries WHERE tenant IN ({tenants}) GROUP BY tenant,currency
        )
        SELECT count(*) FROM balances b
        LEFT JOIN states s USING (tenant,currency)
        LEFT JOIN postings p USING (tenant,currency)
        WHERE b.tenant IN ({tenants}) AND
            (b.available <> {FUNDS}+coalesce(p.delta,0)
             OR coalesce(p.transit,0) <> coalesce(s.held,0)
             OR coalesce(p.paid,0) <> coalesce(s.settled,0)
             OR b.available+coalesce(s.held,0)+coalesce(s.settled,0) <> {FUNDS})
    """)
    assert result == "0", f"{result} balance groups failed to reconcile"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--chaos", action="store_true")
    opts = parser.parse_args()
    os.chdir(ROOT)
    try:
        exercise(opts.chaos)
    except Exception:
        subprocess.run(
            ["docker", "compose", "-p", "payout-router-local", "-f", "deploy/local/compose.yaml",
             "logs", "--tail", "30", "api", "dispatcher", "reconciler", "relay", "consumer"],
            timeout=20, check=False,
        )
        raise


if __name__ == "__main__":
    main()

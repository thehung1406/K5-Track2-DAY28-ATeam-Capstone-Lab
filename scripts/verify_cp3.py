"""CP3 Verification Script: Lakehouse Bronze->Silver->Contract->Gold->Publish.

Tests all 4 mandatory CP3 self-checks and saves sanitized evidence to evidence/cp3-lakehouse.txt.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts._common import load_dotenv_if_present, pg_exec


def _run_full_cdc_cycle(
    client: httpx.Client,
    run_id: str,
    wait_for_change: bool = False,
    timeout_s: float = 20.0,
) -> dict:
    deadline = time.monotonic() + timeout_s
    b_json: dict = {}
    while True:
        b = client.post("/steps/bronze", json={"airflow_run_id": run_id})
        b.raise_for_status()
        b_json = b.json()
        has_bronze_data = int(b_json.get("total_rows", 0)) > 0
        changed = bool(b_json.get("changed", False))

        if changed or (has_bronze_data and not wait_for_change) or time.monotonic() >= deadline:
            break
        time.sleep(1.5)

    if int(b_json.get("total_rows", 0)) == 0:
        raise RuntimeError(f"bronze/cdc has 0 rows after {timeout_s}s; cannot proceed to silver: {b_json}")

    s = client.post("/steps/silver", json={"airflow_run_id": run_id})
    s.raise_for_status()
    c = client.post("/steps/contract", json={"airflow_run_id": run_id})
    if c.status_code == 422:
        return {"bronze": b_json, "contract_422": c.json()}
    c.raise_for_status()
    g = client.post("/steps/gold", json={"airflow_run_id": run_id})
    g.raise_for_status()
    p = client.post("/steps/publish", json={"airflow_run_id": run_id})
    p.raise_for_status()
    return {"bronze": b_json, "gold": g.json(), "publish": p.json()}


def main() -> None:
    load_dotenv_if_present()
    pipeline_url = os.getenv("PIPELINE_URL", "http://127.0.0.1:28116").rstrip("/")
    token = os.getenv("PIPELINE_TOKEN", "")
    if not token:
        raise RuntimeError("PIPELINE_TOKEN must be set in environment or .env")

    headers = {"Authorization": f"Bearer {token}"}
    client = httpx.Client(base_url=pipeline_url, headers=headers, timeout=60.0)
    lines: list[str] = ["=== CP3 VERIFICATION: LAKEHOUSE & CONTRACT ==="]

    # Ensure initial publication exists (wait for snapshot if bronze is empty)
    init_res = _run_full_cdc_cycle(client, "verify-cp3-init", wait_for_change=False, timeout_s=30.0)
    assert "contract_422" not in init_res, init_res
    pub0 = client.get("/publication").json()
    v0 = int(pub0["gold_version"])
    lines.append(f"[INFO] Initial published gold_version={v0}")

    # Check 1: Update source -> gold_version increments & GET /facts/<id> reflects change
    row_str = pg_exec(
        "SELECT id || '|' || credit_vnd FROM crm.accounts WHERE segment = 'sme' ORDER BY id LIMIT 1;"
    )
    acc_id, orig_credit_s = row_str.split("|", 1)
    orig_credit = int(orig_credit_s)
    new_credit = 333_000_000 if orig_credit != 333_000_000 else 334_000_000
    pg_exec(
        f"UPDATE crm.accounts SET credit_vnd = {new_credit}, updated_at = now() WHERE id = '{acc_id}';"
    )

    res1 = _run_full_cdc_cycle(client, "verify-cp3-update", wait_for_change=True, timeout_s=20.0)
    assert "contract_422" not in res1, res1
    pub1 = client.get("/publication").json()
    v1 = int(pub1["gold_version"])
    fact1 = client.get(f"/facts/{acc_id}").json()
    assert v1 > v0, f"Expected gold_version > {v0}, got {v1}"
    assert int(fact1["credit_vnd"]) == new_credit
    lines.append(f"[PASS] Check 1 (Source update -> Gold): {acc_id} gold_version {v0} -> {v1}, credit_vnd={new_credit}")

    # Check 2: Contract violation (SME credit > 400M) -> HTTP 422, Gold unchanged, then fix -> Gold increments
    pg_exec(
        f"UPDATE crm.accounts SET credit_vnd = 950000000, updated_at = now() WHERE id = '{acc_id}';"
    )
    res2 = _run_full_cdc_cycle(client, "verify-cp3-violation", wait_for_change=True, timeout_s=20.0)
    assert "contract_422" in res2, "Expected HTTP 422 on SME cap violation"
    pub_during_fail = client.get("/publication").json()
    assert int(pub_during_fail["gold_version"]) == v1, "Gold version must NOT change on contract failure"
    lines.append(f"[PASS] Check 2a (Contract fail): HTTP 422 returned, failed={json.dumps(res2['contract_422']['failed'])}")

    # Fix source back to original valid credit
    pg_exec(
        f"UPDATE crm.accounts SET credit_vnd = {orig_credit}, updated_at = now() WHERE id = '{acc_id}';"
    )
    res2_fix = _run_full_cdc_cycle(client, "verify-cp3-fix", wait_for_change=True, timeout_s=20.0)
    assert "contract_422" not in res2_fix
    v2 = int(client.get("/publication").json()["gold_version"])
    assert v2 > v1
    lines.append(f"[PASS] Check 2b (Recovered after fix): gold_version {v1} -> {v2}")

    # Check 3: Delete 1 synthetic customer -> disappears from Silver, Gold & serving
    del_id = "C-999999"
    pg_exec(
        f"INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) "
        f"VALUES ('{del_id}', 'Khach Xoa Thu Nghiem', 'Hà Nội', 'sme', 'active', 100000000) "
        f"ON CONFLICT (id) DO NOTHING;"
    )
    _run_full_cdc_cycle(client, "verify-cp3-insert-temp", wait_for_change=True, timeout_s=20.0)
    assert client.get(f"/facts/{del_id}").status_code == 200

    pg_exec(f"DELETE FROM crm.accounts WHERE id = '{del_id}';")
    _run_full_cdc_cycle(client, "verify-cp3-delete-temp", wait_for_change=True, timeout_s=20.0)
    assert client.get(f"/facts/{del_id}").status_code == 404
    lines.append(f"[PASS] Check 3 (Delete propagation): {del_id} appeared then disappeared (404) from Gold")

    # Check 4: Replay bronze twice -> 2nd run changed=false, total_rows unchanged
    r_a = client.post("/steps/bronze", json={"airflow_run_id": "verify-cp3-replay-1"}).json()
    r_b = client.post("/steps/bronze", json={"airflow_run_id": "verify-cp3-replay-2"}).json()
    assert r_b["changed"] is False and r_b["rows"] == 0
    assert r_a["total_rows"] == r_b["total_rows"]
    lines.append(f"[PASS] Check 4 (Bronze idempotency): total_rows={r_b['total_rows']}, changed={r_b['changed']}")

    tables = client.get("/tables").json()
    lineage = client.get("/lineage/events?limit=5").json()
    metrics_text = httpx.get(f"{pipeline_url}/metrics", timeout=10.0).text
    metric_lines = [l for l in metrics_text.splitlines() if l.startswith("day28_pipeline_") and not l.startswith("#")]

    lines.append(f"Tables: {json.dumps(tables)}")
    lines.append(f"Lineage sample count: {lineage['count']}")
    lines.append("Metrics snapshot:")
    lines.extend(f"  {ml}" for ml in metric_lines[:15])

    evidence_path = ROOT / "evidence/cp3-lakehouse.txt"
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()

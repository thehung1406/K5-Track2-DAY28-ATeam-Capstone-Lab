"""CP3 Verification Script: Lakehouse Bronze->Silver->Contract->Gold->Publish.

Tests all 4 mandatory CP3 self-checks and saves sanitized evidence to evidence/cp3-lakehouse.txt.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import httpx
import psycopg

ROOT = Path(__file__).resolve().parent.parent


def _pg_dsn() -> str:
    host = os.getenv("PG_HOST", "127.0.0.1")
    port = os.getenv("PG_PORT", "5432")
    db = os.getenv("PG_DB", "capstone")
    user = os.getenv("PG_ADMIN_USER", "postgres")
    pw = os.getenv("PG_ADMIN_PASSWORD", "")
    if not pw:
        raise RuntimeError("PG_ADMIN_PASSWORD must be set in environment")
    return f"postgresql://{user}:{pw}@{host}:{port}/{db}"


def _run_full_cdc_cycle(client: httpx.Client, run_id: str) -> dict:
    b = client.post("/steps/bronze", json={"airflow_run_id": run_id})
    b.raise_for_status()
    b_json = b.json()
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
    pipeline_url = os.getenv("PIPELINE_URL", "http://127.0.0.1:28116").rstrip("/")
    token = os.getenv("PIPELINE_TOKEN", "")
    if not token:
        raise RuntimeError("PIPELINE_TOKEN must be set in environment")

    headers = {"Authorization": f"Bearer {token}"}
    client = httpx.Client(base_url=pipeline_url, headers=headers, timeout=60.0)
    dsn = _pg_dsn()
    lines: list[str] = ["=== CP3 VERIFICATION: LAKEHOUSE & CONTRACT ==="]

    # Ensure initial publication exists
    init_res = _run_full_cdc_cycle(client, "verify-cp3-init")
    assert "contract_422" not in init_res, init_res
    pub0 = client.get("/publication").json()
    v0 = int(pub0["gold_version"])
    lines.append(f"[INFO] Initial published gold_version={v0}")

    # Check 1: Update source -> gold_version increments & GET /facts/<id> reflects change
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, segment, credit_vnd FROM crm.accounts WHERE segment = 'sme' LIMIT 1")
            acc_id, seg, orig_credit = cur.fetchone()
            new_credit = 333_000_000 if int(orig_credit) != 333_000_000 else 334_000_000
            cur.execute("UPDATE crm.accounts SET credit_vnd = %s, updated_at = now() WHERE id = %s", (new_credit, acc_id))
            conn.commit()

    time.sleep(2)
    res1 = _run_full_cdc_cycle(client, "verify-cp3-update")
    assert "contract_422" not in res1, res1
    pub1 = client.get("/publication").json()
    v1 = int(pub1["gold_version"])
    fact1 = client.get(f"/facts/{acc_id}").json()
    assert v1 > v0, f"Expected gold_version > {v0}, got {v1}"
    assert int(fact1["credit_vnd"]) == new_credit
    lines.append(f"[PASS] Check 1 (Source update -> Gold): {acc_id} gold_version {v0} -> {v1}, credit_vnd={new_credit}")

    # Check 2: Contract violation (SME credit > 400M) -> HTTP 422, Gold unchanged, then fix -> Gold increments
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE crm.accounts SET credit_vnd = 950000000, updated_at = now() WHERE id = %s", (acc_id,))
            conn.commit()
    time.sleep(2)
    res2 = _run_full_cdc_cycle(client, "verify-cp3-violation")
    assert "contract_422" in res2, "Expected HTTP 422 on SME cap violation"
    pub_during_fail = client.get("/publication").json()
    assert int(pub_during_fail["gold_version"]) == v1, "Gold version must NOT change on contract failure"
    lines.append(f"[PASS] Check 2a (Contract fail): HTTP 422 returned, failed={json.dumps(res2['contract_422']['failed'])}")

    # Fix source back to original valid credit
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE crm.accounts SET credit_vnd = %s, updated_at = now() WHERE id = %s", (int(orig_credit), acc_id))
            conn.commit()
    time.sleep(2)
    res2_fix = _run_full_cdc_cycle(client, "verify-cp3-fix")
    assert "contract_422" not in res2_fix
    v2 = int(client.get("/publication").json()["gold_version"])
    assert v2 > v1
    lines.append(f"[PASS] Check 2b (Recovered after fix): gold_version {v1} -> {v2}")

    # Check 3: Delete 1 synthetic customer -> disappears from Silver, Gold & serving
    del_id = "C-999999"
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd)
                VALUES (%s, 'Khach Xoa Thu Nghiem', 'Hà Nội', 'sme', 'active', 100000000)
                ON CONFLICT (id) DO NOTHING
                """,
                (del_id,),
            )
            conn.commit()
    time.sleep(2)
    _run_full_cdc_cycle(client, "verify-cp3-insert-temp")
    assert client.get(f"/facts/{del_id}").status_code == 200

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM crm.accounts WHERE id = %s", (del_id,))
            conn.commit()
    time.sleep(2)
    _run_full_cdc_cycle(client, "verify-cp3-delete-temp")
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

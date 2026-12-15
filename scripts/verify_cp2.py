"""CP2 Verification Script: Deterministic Data, Postgres, Debezium CDC, Kafka topics.

Writes sanitized output to evidence/cp2-cdc.txt.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx
import psycopg

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from data.generator import generate_all


def _pg_dsn() -> str:
    host = os.getenv("PG_HOST", "127.0.0.1")
    port = os.getenv("PG_PORT", "5432")
    db = os.getenv("PG_DB", "capstone")
    user = os.getenv("PG_ADMIN_USER", "postgres")
    pw = os.getenv("PG_ADMIN_PASSWORD", "")
    if not pw:
        raise RuntimeError("PG_ADMIN_PASSWORD must be set in environment")
    return f"postgresql://{user}:{pw}@{host}:{port}/{db}"


def _kafka_exec(cmd: str) -> str:
    res = subprocess.run(
        ["docker", "exec", "vin-day28-kafka", "/bin/sh", "-c", cmd],
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def main() -> None:
    lines: list[str] = ["=== CP2 VERIFICATION: DATA & CDC ==="]

    # 1. Deterministic generator checksum test (2 runs)
    with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
        seed = int(os.getenv("DATA_SEED", "282026"))
        m1 = generate_all(seed, Path(d1))
        m2 = generate_all(seed, Path(d2))
        assert m1["combined_sha256"] == m2["combined_sha256"], "Checksum mismatch across 2 runs"
        lines.append(f"[PASS] Deterministic generator seed={seed}")
        lines.append(f"  Run1 sha256={m1['combined_sha256']}")
        lines.append(f"  Run2 sha256={m2['combined_sha256']}")
        lines.append(f"  Counts={json.dumps(m1['counts'])}")

    # 2. Postgres row counts
    dsn = _pg_dsn()
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            counts = {}
            for tbl in ("crm.accounts", "erp.orders", "erp.credit_requests"):
                cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                counts[tbl] = int(cur.fetchone()[0])
            assert counts["crm.accounts"] >= 200
            assert counts["erp.orders"] >= 2000
            assert counts["erp.credit_requests"] >= 300
    lines.append(f"[PASS] Postgres row counts: {json.dumps(counts)}")

    # 3. Debezium connector RUNNING
    connect_url = os.getenv("CONNECT_URL", "http://127.0.0.1:28115").rstrip("/")
    status = httpx.get(f"{connect_url}/connectors/vin-pg-cdc/status", timeout=10.0).json()
    assert status["connector"]["state"] == "RUNNING", status
    assert status["tasks"][0]["state"] == "RUNNING", status
    lines.append(f"[PASS] Debezium connector state: {json.dumps(status)}")

    # 4. Kafka topics exist and have snapshot records
    topics_out = _kafka_exec("/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list")
    topics = set(topics_out.splitlines())
    for expected in ("vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"):
        assert expected in topics, f"Missing topic {expected}"
    lines.append("[PASS] Found all 3 CDC topics: vin.crm.accounts, vin.erp.orders, vin.erp.credit_requests")

    # 5. Live CDC update test: change credit_vnd on C-1001 and verify Kafka receives event
    test_id = "C-1001"
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT credit_vnd FROM crm.accounts WHERE id = %s", (test_id,))
            orig_credit = int(cur.fetchone()[0])
            new_credit = 123_000_000 if orig_credit != 123_000_000 else 124_000_000
            cur.execute(
                "UPDATE crm.accounts SET credit_vnd = %s, updated_at = now() WHERE id = %s",
                (new_credit, test_id),
            )
            conn.commit()

    found = False
    for _ in range(15):
        out = _kafka_exec(
            "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 "
            "--topic vin.crm.accounts --from-beginning --timeout-ms 3000"
        )
        if f'"credit_vnd":{new_credit}' in out and f'"id":"{test_id}"' in out:
            found = True
            break
        time.sleep(1)

    # Restore original value
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE crm.accounts SET credit_vnd = %s, updated_at = now() WHERE id = %s",
                (orig_credit, test_id),
            )
            conn.commit()

    assert found, f"Did not observe credit_vnd={new_credit} CDC event in vin.crm.accounts"
    lines.append(f"[PASS] Live CDC update captured for {test_id} (credit_vnd={new_credit}) and restored")

    evidence_path = ROOT / "evidence/cp2-cdc.txt"
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()

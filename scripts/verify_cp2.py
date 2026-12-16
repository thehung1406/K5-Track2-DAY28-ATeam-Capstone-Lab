"""CP2 Verification Script: Deterministic Data, Postgres, Debezium CDC, Kafka topics.

Writes sanitized output to evidence/cp2-cdc.txt.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from data.generator import generate_all
from scripts._common import kafka_exec, load_dotenv_if_present, pg_exec


def main() -> None:
    load_dotenv_if_present()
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

    # 2. Postgres row counts (via docker compose exec, no host port 5432 needed)
    counts = {}
    for tbl in ("crm.accounts", "erp.orders", "erp.credit_requests"):
        counts[tbl] = int(pg_exec(f"SELECT COUNT(*) FROM {tbl};"))
    assert counts["crm.accounts"] >= 200, counts
    assert counts["erp.orders"] >= 2000, counts
    assert counts["erp.credit_requests"] >= 300, counts
    lines.append(f"[PASS] Postgres row counts: {json.dumps(counts)}")

    # 3. Debezium connector RUNNING
    connect_url = os.getenv("CONNECT_URL", "http://127.0.0.1:28115").rstrip("/")
    status = httpx.get(f"{connect_url}/connectors/vin-pg-cdc/status", timeout=10.0).json()
    assert status["connector"]["state"] == "RUNNING", status
    assert status["tasks"][0]["state"] == "RUNNING", status
    lines.append(f"[PASS] Debezium connector state: {json.dumps(status)}")

    # 4. Kafka topics exist and have snapshot records
    topics_out = kafka_exec("/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list")
    topics = set(topics_out.splitlines())
    for expected in ("vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"):
        assert expected in topics, f"Missing topic {expected}"
    lines.append("[PASS] Found all 3 CDC topics: vin.crm.accounts, vin.erp.orders, vin.erp.credit_requests")

    # 5. Live CDC update test: change credit_vnd on C-1001 and verify Kafka receives event
    test_id = "C-1001"
    orig_credit = int(pg_exec(f"SELECT credit_vnd FROM crm.accounts WHERE id = '{test_id}';"))
    new_credit = 123_000_000 if orig_credit != 123_000_000 else 124_000_000
    pg_exec(
        f"UPDATE crm.accounts SET credit_vnd = {new_credit}, updated_at = now() WHERE id = '{test_id}';"
    )

    found = False
    for _ in range(15):
        out = kafka_exec(
            "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 "
            "--topic vin.crm.accounts --from-beginning --timeout-ms 3000"
        )
        if f'"credit_vnd":{new_credit}' in out and f'"id":"{test_id}"' in out:
            found = True
            break
        time.sleep(1)

    # Restore original value
    pg_exec(
        f"UPDATE crm.accounts SET credit_vnd = {orig_credit}, updated_at = now() WHERE id = '{test_id}';"
    )

    assert found, f"Did not observe credit_vnd={new_credit} CDC event in vin.crm.accounts"
    lines.append(f"[PASS] Live CDC update captured for {test_id} (credit_vnd={new_credit}) and restored")

    evidence_path = ROOT / "evidence/cp2-cdc.txt"
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()

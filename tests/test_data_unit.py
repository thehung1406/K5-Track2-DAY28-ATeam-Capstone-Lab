"""Unit tests for Data & Lakehouse (CP2 + CP3) runnable locally without Docker."""

from __future__ import annotations

import ast
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "pipeline"))

from data.generator import SEGMENT_CAPS_VND, generate_all  # noqa: E402


class TestDeterministicGenerator(unittest.TestCase):
    def test_same_seed_produces_identical_sha256(self) -> None:
        with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
            m1 = generate_all(282026, Path(d1))
            m2 = generate_all(282026, Path(d2))
            self.assertEqual(m1["combined_sha256"], m2["combined_sha256"])
            self.assertEqual(m1["checksums"], m2["checksums"])

            # Verify scale & data invariants
            self.assertGreaterEqual(m1["counts"]["accounts.jsonl"], 200)
            self.assertGreaterEqual(m1["counts"]["orders.jsonl"], 2000)
            self.assertGreaterEqual(m1["counts"]["credit_requests.jsonl"], 300)
            self.assertGreaterEqual(m1["counts"]["documents.jsonl"], 40)

            accounts = [json.loads(l) for l in (Path(d1) / "accounts.jsonl").read_text("utf-8").splitlines()]
            regions = {a["region"] for a in accounts}
            self.assertEqual(len(regions), 8)
            for acc in accounts:
                self.assertLessEqual(acc["credit_vnd"], SEGMENT_CAPS_VND[acc["segment"]])
                self.assertEqual(acc["credit_vnd"] % 1_000_000, 0)

            docs = [json.loads(l) for l in (Path(d1) / "documents.jsonl").read_text("utf-8").splitlines()]
            doc_ids = {d["id"] for d in docs}
            self.assertIn("DOC-VENDOR-07", doc_ids)
            self.assertTrue(any(d["min_role"] == "analyst" for d in docs))
            self.assertTrue(any(d["min_role"] == "admin" for d in docs))

    def test_different_seed_changes_checksum(self) -> None:
        with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
            m1 = generate_all(282026, Path(d1))
            m2 = generate_all(999999, Path(d2))
            self.assertNotEqual(m1["combined_sha256"], m2["combined_sha256"])


class TestLakehouseTransformsAndContracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import yaml  # noqa: F401
        import duckdb  # noqa: F401
        import pyarrow  # noqa: F401

    def test_silver_dedup_delete_and_gold_aggregation(self) -> None:
        import yaml
        from app.transforms import (
            build_gold_tables,
            build_silver_tables,
            evaluate_contracts,
            rows_to_bronze_arrow,
            validate_cdc_record,
        )

        # Build valid + update + delete + tombstone + bad envelope events
        raw_events = [
            (
                "vin.crm.accounts",
                0,
                1,
                {"id": "C-1001"},
                {
                    "op": "r",
                    "after": {
                        "id": "C-1001",
                        "display_name": "Cong ty A",
                        "region": "Hà Nội",
                        "segment": "sme",
                        "status": "active",
                        "credit_vnd": 100_000_000,
                        "updated_at": "2026-01-01T00:00:00+00:00",
                    },
                    "source": {"ts_ms": 1700000000000},
                },
            ),
            (
                "vin.crm.accounts",
                0,
                2,
                {"id": "C-1001"},
                {
                    "op": "u",
                    "after": {
                        "id": "C-1001",
                        "display_name": "Cong ty A",
                        "region": "Hà Nội",
                        "segment": "sme",
                        "status": "active",
                        "credit_vnd": 250_000_000,
                        "updated_at": "2026-01-02T00:00:00+00:00",
                    },
                    "source": {"ts_ms": 1700000005000},
                },
            ),
            (
                "vin.crm.accounts",
                0,
                3,
                {"id": "C-1002"},
                {
                    "op": "c",
                    "after": {
                        "id": "C-1002",
                        "display_name": "Cong ty B",
                        "region": "TP.HCM",
                        "segment": "mid",
                        "status": "active",
                        "credit_vnd": 500_000_000,
                        "updated_at": "2026-01-01T00:00:00+00:00",
                    },
                    "source": {"ts_ms": 1700000001000},
                },
            ),
            ("vin.crm.accounts", 0, 4, {"id": "C-1002"}, {"op": "d", "source": {"ts_ms": 1700000006000}}),
            ("vin.crm.accounts", 0, 5, {"id": "C-1002"}, None),  # tombstone
            (
                "vin.erp.orders",
                0,
                1,
                {"id": "O-10001"},
                {
                    "op": "r",
                    "after": {
                        "id": "O-10001",
                        "account_id": "C-1001",
                        "amount_vnd": 120_000_000,
                        "status": "confirmed",
                        "updated_at": "2026-01-02T00:00:00+00:00",
                    },
                },
            ),
            (
                "vin.erp.orders",
                0,
                2,
                {"id": "O-10002"},
                {
                    "op": "r",
                    "after": {
                        "id": "O-10002",
                        "account_id": "C-1001",
                        "amount_vnd": 80_000_000,
                        "status": "paid",
                        "updated_at": "2026-01-03T00:00:00+00:00",
                    },
                },
            ),
            (
                "vin.erp.orders",
                0,
                3,
                {"id": "O-10003"},
                {
                    "op": "r",
                    "after": {
                        "id": "O-10003",
                        "account_id": "C-1001",
                        "amount_vnd": 999_000_000,
                        "status": "draft",
                        "updated_at": "2026-01-03T00:00:00+00:00",
                    },
                },
            ),
            (
                "vin.erp.credit_requests",
                0,
                1,
                {"id": "R-10001"},
                {
                    "op": "r",
                    "after": {
                        "id": "R-10001",
                        "account_id": "C-1001",
                        "requested_vnd": 50_000_000,
                        "reason": "Tang han muc",
                        "status": "submitted",
                        "idempotency_key": "k-1",
                        "updated_at": "2026-01-03T00:00:00+00:00",
                    },
                },
            ),
        ]

        valid_rows = []
        for topic, part, off, k, v in raw_events:
            row, err = validate_cdc_record(topic, part, off, k, v)
            self.assertIsNone(err)
            valid_rows.append(row)

        # Bad envelope should be quarantined
        bad_row, bad_err = validate_cdc_record("vin.crm.accounts", 0, 99, {"id": "BAD-1"}, {"op": "c"})
        self.assertIsNone(bad_row)
        self.assertIsNotNone(bad_err)

        bronze_tbl = rows_to_bronze_arrow(valid_rows)
        silver = build_silver_tables(bronze_tbl)

        accounts = silver["accounts"].to_pylist()
        self.assertEqual(len(accounts), 1)
        self.assertEqual(accounts[0]["id"], "C-1001")
        self.assertEqual(accounts[0]["credit_vnd"], 250_000_000)

        cfg = yaml.safe_load((ROOT / "pipeline/contracts/silver_contract.yaml").read_text("utf-8"))
        ok, results, failed = evaluate_contracts(silver, cfg, ["accounts", "orders", "credit_requests"])
        self.assertTrue(ok, f"Unexpected contract failure: {failed}")
        self.assertGreaterEqual(len(results), 15)

        gold = build_gold_tables(silver["accounts"], silver["orders"], silver["credit_requests"])
        facts = gold["account_facts"].to_pylist()
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0]["confirmed_order_count"], 2)
        self.assertEqual(facts[0]["confirmed_total_vnd"], 200_000_000)
        self.assertEqual(facts[0]["open_credit_requests"], 1)

        # Inject SME cap violation -> contract must fail
        bad_bronze_rows = list(valid_rows)
        bad_row2, _ = validate_cdc_record(
            "vin.crm.accounts",
            0,
            10,
            {"id": "C-1001"},
            {
                "op": "u",
                "after": {
                    "id": "C-1001",
                    "display_name": "Cong ty A",
                    "region": "Hà Nội",
                    "segment": "sme",
                    "status": "active",
                    "credit_vnd": 999_000_000,
                    "updated_at": "2026-01-04T00:00:00+00:00",
                },
            },
        )
        bad_bronze_rows.append(bad_row2)
        bad_silver = build_silver_tables(rows_to_bronze_arrow(bad_bronze_rows))
        ok2, _, failed2 = evaluate_contracts(bad_silver, cfg, ["accounts", "orders", "credit_requests"])
        self.assertFalse(ok2)
        self.assertTrue(any(f["check"] == "accounts_credit_within_segment_cap" for f in failed2))


class TestAirflowDagSyntaxAndApiAuth(unittest.TestCase):
    def test_dag_files_parse_cleanly(self) -> None:
        for dag_file in (
            ROOT / "airflow/dags/cdc_lakehouse_dag.py",
            ROOT / "airflow/dags/docs_lakehouse_dag.py",
        ):
            src = dag_file.read_text(encoding="utf-8")
            ast.parse(src, filename=str(dag_file))
            self.assertIn("AirflowFailException", src)
            self.assertIn("ShortCircuitOperator", src)

    def test_pipeline_fastapi_auth_and_metrics(self) -> None:
        import os
        from fastapi.testclient import TestClient

        os.environ["PIPELINE_TOKEN"] = "unit-test-token-1234567890"
        from app.main import app

        client = TestClient(app)
        self.assertEqual(client.get("/health").status_code, 200)
        m_resp = client.get("/metrics")
        self.assertEqual(m_resp.status_code, 200)
        self.assertIn("day28_pipeline_steps_total", m_resp.text)

        self.assertEqual(client.post("/steps/bronze", json={"airflow_run_id": "t"}).status_code, 401)
        self.assertEqual(
            client.post(
                "/steps/bronze",
                json={"airflow_run_id": "t"},
                headers={"Authorization": "Bearer wrong-token"},
            ).status_code,
            403,
        )

    def test_review_fixes_debezium_eol_and_docs_fallback(self) -> None:
        from app.docs_steps import _read_source_documents

        connector = json.loads((ROOT / "data/debezium/connector.json").read_text(encoding="utf-8"))
        self.assertEqual(connector["time.precision.mode"], "isostring")

        gitattrs = (ROOT / ".gitattributes").read_text(encoding="utf-8")
        self.assertIn("eol=lf", gitattrs)

        for sh_rel in ("data/initdb/01-init-capstone.sh", "data/debezium/register.sh"):
            raw = (ROOT / sh_rel).read_bytes()
            self.assertNotIn(b"\r\n", raw, f"CRLF detected in {sh_rel}")

        with tempfile.TemporaryDirectory() as tmpdir:
            docs_file = Path(tmpdir) / "documents.jsonl"
            docs = _read_source_documents(docs_file)
            self.assertGreaterEqual(len(docs), 40)
            self.assertTrue(any(d["id"] == "DOC-VENDOR-07" for d in docs))


if __name__ == "__main__":
    unittest.main()

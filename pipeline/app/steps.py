"""CDC Lakehouse pipeline steps: bronze -> silver -> contract -> gold -> publish."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import yaml
from confluent_kafka import Consumer, KafkaException, TopicPartition

from app.config import Settings
from app.lineage import emit_lineage_event
from app.metrics import (
    PIPELINE_CDC_DELAY_SECONDS,
    PIPELINE_CONTRACT_FAILURES_TOTAL,
    PIPELINE_GOLD_VERSION,
    PIPELINE_PUBLISHED_SECONDS,
    PIPELINE_STEPS_TOTAL,
)
from app.storage import LakeStorage
from app.transforms import (
    build_gold_tables,
    build_silver_tables,
    evaluate_contracts,
    rows_to_bronze_arrow,
    validate_cdc_record,
)

CDC_TOPICS = (
    "vin.crm.accounts",
    "vin.erp.orders",
    "vin.erp.credit_requests",
)
SILVER_DATASETS = ["accounts", "orders", "credit_requests"]


class ContractViolationError(Exception):
    """Raised when Silver or Docs fails ODCS SQL contract checks."""

    def __init__(self, message: str, failed: list[dict[str, Any]]) -> None:
        super().__init__(message)
        self.message = message
        self.failed = failed


def _load_contract_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _max_processed_offsets(storage: LakeStorage) -> dict[tuple[str, int], int]:
    """Read max processed offset per (topic, partition) from Delta bronze/cdc + quarantine checkpoint."""
    offsets: dict[tuple[str, int], int] = {}
    bronze_tbl = storage.read_delta("bronze/cdc")
    if bronze_tbl is not None and bronze_tbl.num_rows > 0:
        con = duckdb.connect(database=":memory:")
        con.register("bronze_cdc", bronze_tbl)
        rows = con.execute(
            "SELECT topic, partition_id, MAX(offset_id) FROM bronze_cdc GROUP BY topic, partition_id"
        ).fetchall()
        for topic, part, max_off in rows:
            offsets[(str(topic), int(part))] = int(max_off)

    ckpt = storage.get_json("manifests/bronze_quarantined_offsets.json") or {}
    for k, val in ckpt.items():
        if "|" in k:
            topic, part_s = k.rsplit("|", 1)
            key = (topic, int(part_s))
            offsets[key] = max(offsets.get(key, -1), int(val))
    return offsets


def run_bronze(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(storage, "bronze", airflow_run_id, "START", inputs=list(CDC_TOPICS))
    try:
        processed = _max_processed_offsets(storage)
        consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "group.id": "vin-day28-pipeline-bronze",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        valid_rows: list[dict[str, Any]] = []
        quarantine_rows: list[dict[str, Any]] = []
        quarantined_max = dict(
            storage.get_json("manifests/bronze_quarantined_offsets.json") or {}
        )

        try:
            md = consumer.list_topics(timeout=10.0)
            assignments: list[TopicPartition] = []
            target_ends: dict[tuple[str, int], int] = {}

            for topic in CDC_TOPICS:
                t_meta = md.topics.get(topic)
                if t_meta is None or t_meta.error is not None:
                    continue
                for part_id in t_meta.partitions:
                    tp = TopicPartition(topic, part_id)
                    low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                    last_seen = processed.get((topic, part_id), -1)
                    start_off = max(low, last_seen + 1)
                    if start_off < high:
                        assignments.append(TopicPartition(topic, part_id, start_off))
                        target_ends[(topic, part_id)] = high - 1

            if assignments:
                consumer.assign(assignments)
                done_parts: set[tuple[str, int]] = set()
                deadline = time.monotonic() + 12.0
                max_batch = 25000

                while (
                    len(done_parts) < len(assignments)
                    and len(valid_rows) + len(quarantine_rows) < max_batch
                    and time.monotonic() < deadline
                ):
                    msg = consumer.poll(0.5)
                    if msg is None:
                        continue
                    if msg.error():
                        raise KafkaException(msg.error())

                    tp_key = (msg.topic(), msg.partition())
                    offset = int(msg.offset())

                    try:
                        key_obj = json.loads(msg.key().decode("utf-8")) if msg.key() is not None else None
                    except Exception:
                        key_obj = None
                    try:
                        val_obj = json.loads(msg.value().decode("utf-8")) if msg.value() is not None else None
                    except Exception:
                        val_obj = "__invalid_json__"

                    row, err = validate_cdc_record(
                        msg.topic(), msg.partition(), offset, key_obj, val_obj
                    )
                    if err is not None or row is None:
                        quarantine_rows.append(
                            {
                                "topic": msg.topic(),
                                "partition": msg.partition(),
                                "offset": offset,
                                "reason": err or "unknown_error",
                                "airflow_run_id": airflow_run_id,
                            }
                        )
                        q_key = f"{msg.topic()}|{msg.partition()}"
                        quarantined_max[q_key] = max(int(quarantined_max.get(q_key, -1)), offset)
                        PIPELINE_CONTRACT_FAILURES_TOTAL.labels(
                            dataset="bronze_cdc", check="envelope"
                        ).inc()
                    else:
                        valid_rows.append(row)

                    if offset >= target_ends.get(tp_key, -1):
                        done_parts.add(tp_key)
        finally:
            consumer.close()

        if quarantine_rows:
            ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            storage.put_json(f"quarantine/bronze_{ts_tag}.json", quarantine_rows)
            storage.put_json("manifests/bronze_quarantined_offsets.json", quarantined_max)

        changed = len(valid_rows) > 0
        if changed:
            bronze_arrow = rows_to_bronze_arrow(valid_rows)
            storage.write_delta("bronze/cdc", bronze_arrow, mode="append")

        total_tbl = storage.read_delta("bronze/cdc")
        total_rows = total_tbl.num_rows if total_tbl is not None else 0
        emit_lineage_event(
            storage,
            "bronze",
            airflow_run_id,
            "COMPLETE",
            inputs=list(CDC_TOPICS),
            outputs=[("bronze/cdc", total_rows)],
        )
        PIPELINE_STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
        return {
            "step": "bronze",
            "changed": changed,
            "rows": len(valid_rows),
            "total_rows": total_rows,
            "quarantined": len(quarantine_rows),
        }
    except Exception as exc:
        emit_lineage_event(storage, "bronze", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="bronze", outcome="error").inc()
        raise


def run_silver(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(storage, "silver", airflow_run_id, "START", inputs=["bronze/cdc"])
    try:
        bronze_tbl = storage.read_delta("bronze/cdc")
        if bronze_tbl is None:
            raise RuntimeError("bronze/cdc does not exist yet")

        silver_tables = build_silver_tables(bronze_tbl)
        outputs: list[tuple[str, int]] = []
        counts: dict[str, int] = {}
        for name in SILVER_DATASETS:
            tbl = silver_tables[name]
            storage.write_delta(f"silver/{name}", tbl, mode="overwrite")
            outputs.append((f"silver/{name}", tbl.num_rows))
            counts[name] = tbl.num_rows

        emit_lineage_event(
            storage,
            "silver",
            airflow_run_id,
            "COMPLETE",
            inputs=["bronze/cdc"],
            outputs=outputs,
        )
        PIPELINE_STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
        return {"step": "silver", "changed": True, "counts": counts}
    except Exception as exc:
        emit_lineage_event(storage, "silver", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="silver", outcome="error").inc()
        raise


def run_contract(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    inputs = [f"silver/{ds}" for ds in SILVER_DATASETS]
    emit_lineage_event(storage, "contract", airflow_run_id, "START", inputs=inputs)
    try:
        tables = {}
        for ds in SILVER_DATASETS:
            tbl = storage.read_delta(f"silver/{ds}")
            if tbl is None:
                raise RuntimeError(f"silver/{ds} does not exist yet")
            tables[ds] = tbl

        cfg = _load_contract_yaml(settings.contract_path)
        ok, results, failed = evaluate_contracts(tables, cfg, SILVER_DATASETS)

        ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        report = {
            "airflow_run_id": airflow_run_id,
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "ok": ok,
            "total_checks": len(results),
            "failed_count": len(failed),
            "results": results,
        }
        storage.put_json(f"contracts/silver_{ts_tag}.json", report)

        if not ok:
            for f_item in failed:
                PIPELINE_CONTRACT_FAILURES_TOTAL.labels(
                    dataset=f_item["dataset"], check=f_item["check"]
                ).inc()
            quarantine_payload = {
                "airflow_run_id": airflow_run_id,
                "quarantined_at": datetime.now(timezone.utc).isoformat(),
                "failed": failed,
            }
            storage.put_json(f"quarantine/contract_{ts_tag}.json", quarantine_payload)
            msg = f"Silver data contract failed ({len(failed)} checks)"
            emit_lineage_event(
                storage, "contract", airflow_run_id, "FAIL", inputs=inputs, error_message=msg
            )
            PIPELINE_STEPS_TOTAL.labels(step="contract", outcome="failed").inc()
            raise ContractViolationError(msg, failed)

        emit_lineage_event(
            storage,
            "contract",
            airflow_run_id,
            "COMPLETE",
            inputs=inputs,
            outputs=[("contracts/report", len(results))],
        )
        PIPELINE_STEPS_TOTAL.labels(step="contract", outcome="ok").inc()
        return {"step": "contract", "changed": True, "ok": True, "checks": len(results)}
    except ContractViolationError:
        raise
    except Exception as exc:
        emit_lineage_event(storage, "contract", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="contract", outcome="error").inc()
        raise


def run_gold(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    inputs = [f"silver/{ds}" for ds in SILVER_DATASETS]
    emit_lineage_event(storage, "gold", airflow_run_id, "START", inputs=inputs)
    try:
        acc_tbl = storage.read_delta("silver/accounts")
        ord_tbl = storage.read_delta("silver/orders")
        req_tbl = storage.read_delta("silver/credit_requests")
        if acc_tbl is None or ord_tbl is None or req_tbl is None:
            raise RuntimeError("Missing silver tables for Gold build")

        gold_tables = build_gold_tables(acc_tbl, ord_tbl, req_tbl)
        facts_ver = storage.write_delta("gold/account_facts", gold_tables["account_facts"], mode="overwrite")
        region_ver = storage.write_delta("gold/region_summary", gold_tables["region_summary"], mode="overwrite")

        emit_lineage_event(
            storage,
            "gold",
            airflow_run_id,
            "COMPLETE",
            inputs=inputs,
            outputs=[
                ("gold/account_facts", gold_tables["account_facts"].num_rows),
                ("gold/region_summary", gold_tables["region_summary"].num_rows),
            ],
        )
        PIPELINE_STEPS_TOTAL.labels(step="gold", outcome="ok").inc()
        return {
            "step": "gold",
            "changed": True,
            "gold_version": facts_ver,
            "region_summary_version": region_ver,
            "account_facts_rows": gold_tables["account_facts"].num_rows,
            "region_summary_rows": gold_tables["region_summary"].num_rows,
        }
    except Exception as exc:
        emit_lineage_event(storage, "gold", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="gold", outcome="error").inc()
        raise


def run_publish(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(
        storage,
        "publish",
        airflow_run_id,
        "START",
        inputs=["gold/account_facts", "gold/region_summary"],
    )
    try:
        info = storage.table_info("gold/account_facts")
        if info is None:
            raise RuntimeError("gold/account_facts does not exist yet")

        gold_version = int(info["version"])
        region_info = storage.table_info("gold/region_summary")
        region_version = int(region_info["version"]) if region_info is not None else gold_version
        facts_tbl = storage.read_delta("gold/account_facts", version=gold_version)
        assert facts_tbl is not None
        rows = facts_tbl.to_pylist()
        now_dt = datetime.now(timezone.utc)

        with psycopg.connect(settings.ingest_dsn, autocommit=False) as conn:
            with conn.cursor() as cur:
                account_ids = [r["account_id"] for r in rows]
                if account_ids:
                    cur.execute(
                        "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                        (account_ids,),
                    )
                    payload = [
                        {
                            **r,
                            "gold_version": gold_version,
                            "published_at": now_dt,
                        }
                        for r in rows
                    ]
                    cur.executemany(
                        """
                        INSERT INTO serving.account_features (
                            account_id, display_name, region, segment, status,
                            credit_vnd, confirmed_order_count, confirmed_total_vnd,
                            open_credit_requests, gold_version, published_at
                        )
                        VALUES (
                            %(account_id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s,
                            %(credit_vnd)s, %(confirmed_order_count)s, %(confirmed_total_vnd)s,
                            %(open_credit_requests)s, %(gold_version)s, %(published_at)s
                        )
                        ON CONFLICT (account_id) DO UPDATE SET
                            display_name = EXCLUDED.display_name,
                            region = EXCLUDED.region,
                            segment = EXCLUDED.segment,
                            status = EXCLUDED.status,
                            credit_vnd = EXCLUDED.credit_vnd,
                            confirmed_order_count = EXCLUDED.confirmed_order_count,
                            confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                            open_credit_requests = EXCLUDED.open_credit_requests,
                            gold_version = EXCLUDED.gold_version,
                            published_at = EXCLUDED.published_at
                        """,
                        payload,
                    )
                else:
                    cur.execute("DELETE FROM serving.account_features")
                conn.commit()

        cdc_delay = 0.0
        bronze_tbl = storage.read_delta("bronze/cdc")
        if bronze_tbl is not None and bronze_tbl.num_rows > 0:
            con = duckdb.connect(database=":memory:")
            con.register("bronze_cdc", bronze_tbl)
            max_ms_row = con.execute(
                "SELECT MAX(source_ms) FROM bronze_cdc WHERE source_ms > 0"
            ).fetchone()
            if max_ms_row and max_ms_row[0]:
                cdc_delay = max(0.0, time.time() - (float(max_ms_row[0]) / 1000.0))

        manifest = {
            "gold_version": gold_version,
            "region_summary_version": region_version,
            "published_at": now_dt.isoformat(),
            "published_unix": now_dt.timestamp(),
            "cdc_delay_seconds": round(cdc_delay, 3),
            "airflow_run_id": airflow_run_id,
            "account_facts_rows": len(rows),
        }
        storage.put_json("manifests/latest.json", manifest)

        PIPELINE_GOLD_VERSION.set(gold_version)
        PIPELINE_PUBLISHED_SECONDS.set(now_dt.timestamp())
        PIPELINE_CDC_DELAY_SECONDS.set(cdc_delay)

        emit_lineage_event(
            storage,
            "publish",
            airflow_run_id,
            "COMPLETE",
            inputs=["gold/account_facts"],
            outputs=[("serving.account_features", len(rows))],
        )
        PIPELINE_STEPS_TOTAL.labels(step="publish", outcome="ok").inc()
        return {"step": "publish", "changed": True, **manifest}
    except Exception as exc:
        emit_lineage_event(storage, "publish", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="publish", outcome="error").inc()
        raise

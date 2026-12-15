"""Airflow DAG 1: CDC Lakehouse pipeline (bronze -> silver -> contract -> gold -> publish)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.getenv("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")


def _call_pipeline_step(step: str, **context: Any) -> dict[str, Any]:
    run_id = str(context.get("run_id", "manual"))
    url = f"{PIPELINE_URL}/steps/{step}"
    payload = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            # Data contract violation: fail immediately without retrying.
            raise AirflowFailException(f"Contract check failed (HTTP 422): {body}") from exc
        raise RuntimeError(f"Pipeline step {step} HTTP {exc.code}: {body}") from exc


def _bronze_step(**context: Any) -> bool:
    result = _call_pipeline_step("bronze", **context)
    return bool(result.get("changed", False))


def _silver_step(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("silver", **context)


def _contract_step(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("contract", **context)


def _gold_step(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("gold", **context)


def _publish_step(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("publish", **context)


with DAG(
    dag_id="cdc_lakehouse",
    description="CDC Bronze -> Silver -> Contract -> Gold -> Publish every minute",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["day28", "cdc", "lakehouse"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_bronze_step,
    )
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_silver_step,
    )
    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=_contract_step,
        retries=0,
    )
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_gold_step,
    )
    publish = PythonOperator(
        task_id="publish",
        python_callable=_publish_step,
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish

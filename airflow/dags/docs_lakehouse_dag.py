"""Airflow DAG 2: Policy documents pipeline (docs_bronze -> docs_silver -> docs_contract -> docs_embed)."""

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
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            raise AirflowFailException(f"Docs contract check failed (HTTP 422): {body}") from exc
        raise RuntimeError(f"Pipeline step {step} HTTP {exc.code}: {body}") from exc


def _docs_bronze(**context: Any) -> bool:
    result = _call_pipeline_step("docs_bronze", **context)
    return bool(result.get("changed", False))


def _docs_silver(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("docs_silver", **context)


def _docs_contract(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("docs_contract", **context)


def _docs_embed(**context: Any) -> dict[str, Any]:
    return _call_pipeline_step("docs_embed", **context)


with DAG(
    dag_id="docs_lakehouse",
    description="Policy Documents Bronze -> Silver -> Contract -> Qdrant Embed every 10 minutes",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
    },
    tags=["day28", "docs", "qdrant"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=_docs_bronze,
    )
    docs_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=_docs_silver,
    )
    docs_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=_docs_contract,
        retries=0,
    )
    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_docs_embed,
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed

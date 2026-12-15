"""OpenLineage event recorder stored in s3://lake/lineage/YYYYMMDD/."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from app.storage import LakeStorage

PRODUCER_URI = "https://vin-day28.local/pipeline"
NAMESPACE = "vin-day28-lakehouse"


def emit_lineage_event(
    storage: LakeStorage,
    step_name: str,
    airflow_run_id: str,
    event_type: str,
    inputs: list[str] | None = None,
    outputs: list[tuple[str, int]] | None = None,
    error_message: str | None = None,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    date_part = now.strftime("%Y%m%d")
    ts_part = now.strftime("%H%M%S%f")
    ol_run_id = str(uuid4())

    out_entries = []
    for name, row_count in outputs or []:
        out_entries.append(
            {
                "namespace": NAMESPACE,
                "name": name,
                "facets": {
                    "outputStatistics": {
                        "_producer": PRODUCER_URI,
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                        "rowCount": int(row_count),
                    }
                },
            }
        )

    run_facets: dict[str, Any] = {
        "airflow_run": {"airflow_run_id": airflow_run_id},
    }
    if error_message:
        run_facets["errorMessage"] = {
            "_producer": PRODUCER_URI,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/ErrorMessageRunFacet.json",
            "message": error_message,
            "programmingLanguage": "python",
        }

    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "run": {"runId": ol_run_id, "facets": run_facets},
        "job": {"namespace": NAMESPACE, "name": f"pipeline.{step_name}"},
        "inputs": [{"namespace": NAMESPACE, "name": n} for n in (inputs or [])],
        "outputs": out_entries,
        "producer": PRODUCER_URI,
    }

    safe_run = "".join(c if c.isalnum() or c in "-_" else "_" for c in airflow_run_id)[:40]
    key = f"lineage/{date_part}/{ts_part}_{step_name}_{event_type}_{safe_run}.json"
    storage.put_json(key, event)
    return event


def list_lineage_events(storage: LakeStorage, limit: int = 20) -> list[dict[str, Any]]:
    keys = sorted(storage.list_keys("lineage/"), reverse=True)[:limit]
    events: list[dict[str, Any]] = []
    for k in keys:
        ev = storage.get_json(k)
        if ev is not None:
            events.append(ev)
    return events

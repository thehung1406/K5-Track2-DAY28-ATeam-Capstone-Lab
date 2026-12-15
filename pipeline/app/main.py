"""FastAPI application for the Capstone Day 28 Lakehouse pipeline."""

from __future__ import annotations

import hmac
from contextlib import asynccontextmanager
from typing import Any

import duckdb
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

from app.config import Settings, load_settings
from app.docs_steps import run_docs_bronze, run_docs_contract, run_docs_embed, run_docs_silver
from app.lineage import list_lineage_events
from app.metrics import (
    PIPELINE_CDC_DELAY_SECONDS,
    PIPELINE_GOLD_VERSION,
    PIPELINE_PUBLISHED_SECONDS,
)
from app.steps import (
    ContractViolationError,
    run_bronze,
    run_contract,
    run_gold,
    run_publish,
    run_silver,
)
from app.storage import LakeStorage


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


def _get_settings() -> Settings:
    return load_settings()


def _get_storage(settings: Settings = Depends(_get_settings)) -> LakeStorage:
    return LakeStorage(settings)


def _require_bearer(
    authorization: str | None = Header(default=None),
    settings: Settings = Depends(_get_settings),
) -> None:
    expected = settings.pipeline_token
    if not expected:
        raise HTTPException(status_code=500, detail="PIPELINE_TOKEN not configured")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization[len("Bearer ") :]
    if not hmac.compare_digest(token.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(status_code=403, detail="Invalid bearer token")


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        settings = load_settings()
        storage = LakeStorage(settings)
        manifest = storage.get_json("manifests/latest.json")
        if manifest:
            PIPELINE_GOLD_VERSION.set(float(manifest.get("gold_version", 0)))
            PIPELINE_PUBLISHED_SECONDS.set(float(manifest.get("published_unix", 0)))
            PIPELINE_CDC_DELAY_SECONDS.set(float(manifest.get("cdc_delay_seconds", 0)))
    except Exception:
        # MinIO may still be starting up; first publish will populate gauges.
        pass
    yield


app = FastAPI(title="vin-day28-pipeline", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


STEP_HANDLERS = {
    "bronze": run_bronze,
    "silver": run_silver,
    "contract": run_contract,
    "gold": run_gold,
    "publish": run_publish,
    "docs_bronze": run_docs_bronze,
    "docs_silver": run_docs_silver,
    "docs_contract": run_docs_contract,
    "docs_embed": run_docs_embed,
}


@app.post("/steps/{step_name}", dependencies=[Depends(_require_bearer)])
def execute_step(
    step_name: str,
    body: StepRequest,
    settings: Settings = Depends(_get_settings),
    storage: LakeStorage = Depends(_get_storage),
) -> Any:
    handler = STEP_HANDLERS.get(step_name)
    if handler is None:
        raise HTTPException(status_code=404, detail=f"Unknown step: {step_name}")
    try:
        return handler(settings, storage, body.airflow_run_id)
    except ContractViolationError as exc:
        return JSONResponse(
            status_code=422,
            content={"message": exc.message, "failed": exc.failed},
        )


@app.get("/publication", dependencies=[Depends(_require_bearer)])
def get_publication(storage: LakeStorage = Depends(_get_storage)) -> dict[str, Any]:
    manifest = storage.get_json("manifests/latest.json")
    if manifest is None:
        raise HTTPException(status_code=404, detail="No Gold version published yet")
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(_require_bearer)])
def get_account_fact(
    account_id: str,
    storage: LakeStorage = Depends(_get_storage),
) -> dict[str, Any]:
    manifest = storage.get_json("manifests/latest.json")
    if manifest is None:
        raise HTTPException(status_code=404, detail="No Gold version published yet")
    gold_version = int(manifest["gold_version"])
    facts_tbl = storage.read_delta("gold/account_facts", version=gold_version)
    if facts_tbl is None:
        raise HTTPException(status_code=404, detail="gold/account_facts unavailable")

    con = duckdb.connect(database=":memory:")
    con.register("account_facts", facts_tbl)
    cur = con.execute("SELECT * FROM account_facts WHERE account_id = ?", [account_id])
    cols = [d[0] for d in cur.description]
    row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold")
    result = dict(zip(cols, row))
    result["gold_version"] = gold_version
    return result


@app.get("/gold/region_summary", dependencies=[Depends(_require_bearer)])
def get_region_summary(storage: LakeStorage = Depends(_get_storage)) -> dict[str, Any]:
    manifest = storage.get_json("manifests/latest.json")
    if manifest is None:
        raise HTTPException(status_code=404, detail="No Gold version published yet")
    gold_version = int(manifest["gold_version"])
    region_version = manifest.get("region_summary_version")
    region_tbl = storage.read_delta(
        "gold/region_summary",
        version=int(region_version) if region_version is not None else None,
    )
    if region_tbl is None:
        raise HTTPException(status_code=404, detail="gold/region_summary unavailable")
    return {
        "gold_version": gold_version,
        "rows": region_tbl.to_pylist(),
    }


@app.get("/tables", dependencies=[Depends(_require_bearer)])
def get_tables(storage: LakeStorage = Depends(_get_storage)) -> dict[str, Any]:
    table_paths = [
        "bronze/cdc",
        "bronze/documents",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "silver/documents",
        "gold/account_facts",
        "gold/region_summary",
    ]
    tables = []
    for path in table_paths:
        info = storage.table_info(path)
        if info is not None:
            tables.append(info)
    return {"tables": tables}


@app.get("/lineage/events", dependencies=[Depends(_require_bearer)])
def get_lineage_events(
    limit: int = Query(default=20, ge=1, le=200),
    storage: LakeStorage = Depends(_get_storage),
) -> dict[str, Any]:
    events = list_lineage_events(storage, limit=limit)
    return {"count": len(events), "events": events}

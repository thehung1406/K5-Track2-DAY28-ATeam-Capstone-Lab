"""Documents pipeline steps: docs_bronze -> docs_silver -> docs_contract -> docs_embed (Qdrant)."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_DNS, uuid5

import httpx
import pyarrow as pa
import yaml
from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels

from app.config import Settings
from app.lineage import emit_lineage_event
from app.metrics import PIPELINE_CONTRACT_FAILURES_TOTAL, PIPELINE_STEPS_TOTAL
from app.steps import ContractViolationError
from app.storage import LakeStorage
from app.transforms import DOCS_BRONZE_SCHEMA, build_docs_silver_table, evaluate_contracts

EMBED_DIM = 384
EMBED_BATCH_SIZE = 16


def _read_source_documents(docs_path: Path) -> list[dict[str, Any]]:
    if not docs_path.exists():
        if docs_path.suffix == ".jsonl":
            from data.generator import DEFAULT_SEED, generate_all

            seed = int(os.getenv("DATA_SEED", str(DEFAULT_SEED)))
            generate_all(seed, docs_path.parent)
        if not docs_path.exists():
            raise FileNotFoundError(f"Documents source path not found: {docs_path}")

    docs: list[dict[str, Any]] = []
    if docs_path.is_file():
        text = docs_path.read_text(encoding="utf-8").strip()
        if docs_path.suffix == ".jsonl":
            for line in text.splitlines():
                if line.strip():
                    docs.append(json.loads(line))
        else:
            parsed = json.loads(text)
            docs.extend(parsed if isinstance(parsed, list) else [parsed])
    else:
        for file_path in sorted(docs_path.glob("*.json*")):
            text = file_path.read_text(encoding="utf-8").strip()
            if not text:
                continue
            if file_path.suffix == ".jsonl":
                for line in text.splitlines():
                    if line.strip():
                        docs.append(json.loads(line))
            else:
                parsed = json.loads(text)
                docs.extend(parsed if isinstance(parsed, list) else [parsed])
    return docs


def _doc_revision(doc: dict[str, Any]) -> str:
    canonical = json.dumps(
        {
            "id": doc.get("id", ""),
            "title": doc.get("title", ""),
            "category": doc.get("category", ""),
            "min_role": doc.get("min_role", ""),
            "content": doc.get("content", ""),
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def run_docs_bronze(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(storage, "docs_bronze", airflow_run_id, "START", inputs=["source/documents"])
    try:
        docs = _read_source_documents(settings.docs_path)
        existing_tbl = storage.read_delta("bronze/documents")
        seen_revisions: set[tuple[str, str]] = set()
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            for row in existing_tbl.to_pylist():
                seen_revisions.add((str(row["doc_id"]), str(row["revision"])))

        now_iso = datetime.now(timezone.utc).isoformat()
        new_rows: list[dict[str, Any]] = []
        for doc in docs:
            doc_id = str(doc.get("id", ""))
            rev = _doc_revision(doc)
            if (doc_id, rev) in seen_revisions:
                continue
            new_rows.append(
                {
                    "doc_id": doc_id,
                    "revision": rev,
                    "title": str(doc.get("title", "")),
                    "category": str(doc.get("category", "")),
                    "min_role": str(doc.get("min_role", "")),
                    "content": str(doc.get("content", "")),
                    "ingested_at": now_iso,
                }
            )

        changed = len(new_rows) > 0
        if changed:
            tbl = pa.Table.from_pylist(new_rows, schema=DOCS_BRONZE_SCHEMA)
            storage.write_delta("bronze/documents", tbl, mode="append")

        total_tbl = storage.read_delta("bronze/documents")
        total_rows = total_tbl.num_rows if total_tbl is not None else 0
        emit_lineage_event(
            storage,
            "docs_bronze",
            airflow_run_id,
            "COMPLETE",
            inputs=["source/documents"],
            outputs=[("bronze/documents", total_rows)],
        )
        PIPELINE_STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
        return {"step": "docs_bronze", "changed": changed, "rows": len(new_rows), "total_rows": total_rows}
    except Exception as exc:
        emit_lineage_event(storage, "docs_bronze", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="docs_bronze", outcome="error").inc()
        raise


def run_docs_silver(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(storage, "docs_silver", airflow_run_id, "START", inputs=["bronze/documents"])
    try:
        bronze_tbl = storage.read_delta("bronze/documents")
        if bronze_tbl is None:
            raise RuntimeError("bronze/documents does not exist yet")
        silver_tbl = build_docs_silver_table(bronze_tbl)
        storage.write_delta("silver/documents", silver_tbl, mode="overwrite")
        emit_lineage_event(
            storage,
            "docs_silver",
            airflow_run_id,
            "COMPLETE",
            inputs=["bronze/documents"],
            outputs=[("silver/documents", silver_tbl.num_rows)],
        )
        PIPELINE_STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
        return {"step": "docs_silver", "changed": True, "rows": silver_tbl.num_rows}
    except Exception as exc:
        emit_lineage_event(storage, "docs_silver", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="docs_silver", outcome="error").inc()
        raise


def run_docs_contract(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(storage, "docs_contract", airflow_run_id, "START", inputs=["silver/documents"])
    try:
        docs_tbl = storage.read_delta("silver/documents")
        if docs_tbl is None:
            raise RuntimeError("silver/documents does not exist yet")

        with settings.contract_path.open("r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}

        ok, results, failed = evaluate_contracts({"documents": docs_tbl}, cfg, ["documents"])
        ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        storage.put_json(
            f"contracts/docs_{ts_tag}.json",
            {
                "airflow_run_id": airflow_run_id,
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "ok": ok,
                "results": results,
            },
        )
        if not ok:
            for item in failed:
                PIPELINE_CONTRACT_FAILURES_TOTAL.labels(
                    dataset=item["dataset"], check=item["check"]
                ).inc()
            storage.put_json(
                f"quarantine/docs_contract_{ts_tag}.json",
                {"airflow_run_id": airflow_run_id, "failed": failed},
            )
            msg = f"Documents contract failed ({len(failed)} checks)"
            emit_lineage_event(
                storage, "docs_contract", airflow_run_id, "FAIL", error_message=msg
            )
            PIPELINE_STEPS_TOTAL.labels(step="docs_contract", outcome="failed").inc()
            raise ContractViolationError(msg, failed)

        emit_lineage_event(
            storage,
            "docs_contract",
            airflow_run_id,
            "COMPLETE",
            inputs=["silver/documents"],
            outputs=[("contracts/docs", len(results))],
        )
        PIPELINE_STEPS_TOTAL.labels(step="docs_contract", outcome="ok").inc()
        return {"step": "docs_contract", "changed": True, "ok": True, "checks": len(results)}
    except ContractViolationError:
        raise
    except Exception as exc:
        emit_lineage_event(storage, "docs_contract", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="docs_contract", outcome="error").inc()
        raise


def _embed_batch(settings: Settings, texts: list[str]) -> list[list[float]]:
    headers = {"Content-Type": "application/json"}
    if settings.litellm_api_key:
        headers["Authorization"] = f"Bearer {settings.litellm_api_key}"

    url = f"{settings.litellm_url.rstrip('/')}/v1/embeddings"
    with httpx.Client(timeout=60.0) as client:
        resp = client.post(url, headers=headers, json={"model": "embed", "input": texts})
        resp.raise_for_status()
        data = resp.json()

    items = sorted(data.get("data", []), key=lambda x: x["index"])
    vectors = [item["embedding"] for item in items]
    if len(vectors) != len(texts):
        raise RuntimeError(f"Expected {len(texts)} embeddings, got {len(vectors)}")
    for v in vectors:
        if len(v) != EMBED_DIM:
            raise RuntimeError(f"Expected embedding dim {EMBED_DIM}, got {len(v)}")
    return vectors


def _deterministic_point_id(doc_id: str) -> str:
    return str(uuid5(NAMESPACE_DNS, f"vin-day28:{doc_id}"))


def run_docs_embed(settings: Settings, storage: LakeStorage, airflow_run_id: str) -> dict[str, Any]:
    emit_lineage_event(storage, "docs_embed", airflow_run_id, "START", inputs=["silver/documents"])
    try:
        docs_tbl = storage.read_delta("silver/documents")
        if docs_tbl is None:
            raise RuntimeError("silver/documents does not exist yet")

        docs = docs_tbl.to_pylist()
        qclient = QdrantClient(url=settings.qdrant_url, api_key=settings.qdrant_api_key or None, timeout=30.0)
        collection = settings.qdrant_collection

        if not qclient.collection_exists(collection):
            qclient.create_collection(
                collection_name=collection,
                vectors_config=qmodels.VectorParams(size=EMBED_DIM, distance=qmodels.Distance.COSINE),
            )
        for field in ("doc_id", "category", "min_role"):
            qclient.create_payload_index(
                collection_name=collection,
                field_name=field,
                field_schema=qmodels.PayloadSchemaType.KEYWORD,
            )

        points: list[qmodels.PointStruct] = []
        active_point_ids: set[str] = set()
        for start in range(0, len(docs), EMBED_BATCH_SIZE):
            batch = docs[start : start + EMBED_BATCH_SIZE]
            texts = [f"{d['title']}\n\n{d['content']}" for d in batch]
            vectors = _embed_batch(settings, texts)
            for doc, vec in zip(batch, vectors):
                pid = _deterministic_point_id(doc["id"])
                active_point_ids.add(pid)
                points.append(
                    qmodels.PointStruct(
                        id=pid,
                        vector=vec,
                        payload={
                            "doc_id": doc["id"],
                            "title": doc["title"],
                            "category": doc["category"],
                            "min_role": doc["min_role"],
                            "content": doc["content"],
                            "revision": doc["revision"],
                        },
                    )
                )

        if points:
            qclient.upsert(collection_name=collection, points=points, wait=True)

        # Delete stale points no longer present in silver/documents
        stale_ids: list[str] = []
        next_page = None
        while True:
            records, next_page = qclient.scroll(
                collection_name=collection,
                limit=256,
                with_payload=False,
                with_vectors=False,
                offset=next_page,
            )
            for rec in records:
                if str(rec.id) not in active_point_ids:
                    stale_ids.append(str(rec.id))
            if next_page is None:
                break

        if stale_ids:
            qclient.delete(
                collection_name=collection,
                points_selector=qmodels.PointIdsList(points=stale_ids),
                wait=True,
            )

        emit_lineage_event(
            storage,
            "docs_embed",
            airflow_run_id,
            "COMPLETE",
            inputs=["silver/documents"],
            outputs=[(f"qdrant/{collection}", len(points))],
        )
        PIPELINE_STEPS_TOTAL.labels(step="docs_embed", outcome="ok").inc()
        return {
            "step": "docs_embed",
            "changed": True,
            "upserted": len(points),
            "deleted_stale": len(stale_ids),
        }
    except Exception as exc:
        emit_lineage_event(storage, "docs_embed", airflow_run_id, "FAIL", error_message=str(exc))
        PIPELINE_STEPS_TOTAL.labels(step="docs_embed", outcome="error").inc()
        raise

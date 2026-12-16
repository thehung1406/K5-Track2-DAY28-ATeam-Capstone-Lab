"""Pure DuckDB & PyArrow transformations for Bronze -> Silver -> Contract -> Gold."""

from __future__ import annotations

import json
import re
from typing import Any

import duckdb
import pyarrow as pa

TOPIC_KEY_PATTERNS: dict[str, re.Pattern[str]] = {
    "vin.crm.accounts": re.compile(r"^C-[0-9]+$"),
    "vin.erp.orders": re.compile(r"^O-[0-9]+$"),
    "vin.erp.credit_requests": re.compile(r"^R-[0-9]+$"),
}
VALID_OPS = {"r", "c", "u", "d"}

BRONZE_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("partition_id", pa.int32()),
        ("offset_id", pa.int64()),
        ("key_id", pa.string()),
        ("op", pa.string()),
        ("after_json", pa.string()),
        ("source_ms", pa.int64()),
    ]
)

ACCOUNTS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("display_name", pa.string()),
        ("region", pa.string()),
        ("segment", pa.string()),
        ("status", pa.string()),
        ("credit_vnd", pa.int64()),
        ("updated_at", pa.string()),
    ]
)

ORDERS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("account_id", pa.string()),
        ("amount_vnd", pa.int64()),
        ("status", pa.string()),
        ("updated_at", pa.string()),
    ]
)

CREDIT_REQUESTS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("account_id", pa.string()),
        ("requested_vnd", pa.int64()),
        ("reason", pa.string()),
        ("status", pa.string()),
        ("idempotency_key", pa.string()),
        ("updated_at", pa.string()),
    ]
)

DOCS_BRONZE_SCHEMA = pa.schema(
    [
        ("doc_id", pa.string()),
        ("revision", pa.string()),
        ("title", pa.string()),
        ("category", pa.string()),
        ("min_role", pa.string()),
        ("content", pa.string()),
        ("ingested_at", pa.string()),
    ]
)

DOCS_SILVER_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("revision", pa.string()),
        ("title", pa.string()),
        ("category", pa.string()),
        ("min_role", pa.string()),
        ("content", pa.string()),
        ("ingested_at", pa.string()),
    ]
)


def _unwrap_payload(obj: Any) -> Any:
    if isinstance(obj, dict) and "payload" in obj and isinstance(obj.get("schema"), dict):
        return obj["payload"]
    return obj


def validate_cdc_record(
    topic: str,
    partition_id: int,
    offset_id: int,
    key_obj: Any,
    value_obj: Any,
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate a Debezium JSON message envelope.

    Returns (bronze_row, None) on success or (None, error_reason) for quarantine.
    """
    if topic not in TOPIC_KEY_PATTERNS:
        return None, f"unexpected_topic:{topic}"

    key_unwrapped = _unwrap_payload(key_obj)
    if not isinstance(key_unwrapped, dict) or not isinstance(key_unwrapped.get("id"), str):
        return None, "missing_or_invalid_key_id"

    key_id = key_unwrapped["id"]
    if not TOPIC_KEY_PATTERNS[topic].match(key_id):
        return None, f"invalid_key_format:{key_id}"

    # Debezium emits a tombstone (null value) after DELETE events.
    if value_obj is None:
        return (
            {
                "topic": topic,
                "partition_id": int(partition_id),
                "offset_id": int(offset_id),
                "key_id": key_id,
                "op": "tombstone",
                "after_json": None,
                "source_ms": 0,
            },
            None,
        )

    val_unwrapped = _unwrap_payload(value_obj)
    if not isinstance(val_unwrapped, dict):
        return None, "value_not_object"

    op = val_unwrapped.get("op")
    if op not in VALID_OPS:
        return None, f"invalid_op:{op}"

    source = val_unwrapped.get("source")
    source_ms = 0
    if isinstance(source, dict) and isinstance(source.get("ts_ms"), (int, float)):
        source_ms = int(source["ts_ms"])
    elif isinstance(val_unwrapped.get("ts_ms"), (int, float)):
        source_ms = int(val_unwrapped["ts_ms"])

    if op == "d":
        return (
            {
                "topic": topic,
                "partition_id": int(partition_id),
                "offset_id": int(offset_id),
                "key_id": key_id,
                "op": "d",
                "after_json": None,
                "source_ms": source_ms,
            },
            None,
        )

    after = val_unwrapped.get("after")
    if not isinstance(after, dict) or after.get("id") != key_id:
        return None, "missing_or_mismatched_after"

    return (
        {
            "topic": topic,
            "partition_id": int(partition_id),
            "offset_id": int(offset_id),
            "key_id": key_id,
            "op": op,
            "after_json": json.dumps(after, ensure_ascii=False, sort_keys=True),
            "source_ms": source_ms,
        },
        None,
    )


def rows_to_bronze_arrow(rows: list[dict[str, Any]]) -> pa.Table:
    if not rows:
        return BRONZE_SCHEMA.empty_table()
    return pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA)


def _latest_active_payloads(bronze_arrow: pa.Table, topic: str) -> list[dict[str, Any]]:
    if bronze_arrow.num_rows == 0:
        return []
    con = duckdb.connect(database=":memory:")
    con.register("bronze_cdc", bronze_arrow)
    cur = con.execute(
        """
        WITH ranked AS (
            SELECT
                key_id,
                op,
                after_json,
                ROW_NUMBER() OVER (
                    PARTITION BY key_id
                    ORDER BY offset_id DESC, partition_id DESC
                ) AS rn
            FROM bronze_cdc
            WHERE topic = ?
        )
        SELECT after_json
        FROM ranked
        WHERE rn = 1
          AND op NOT IN ('d', 'tombstone')
          AND after_json IS NOT NULL
        ORDER BY key_id
        """,
        [topic],
    )
    return [json.loads(r[0]) for r in cur.fetchall()]


def build_silver_tables(bronze_arrow: pa.Table) -> dict[str, pa.Table]:
    """Deduplicate CDC events per key using DuckDB and emit typed Silver tables."""
    acc_rows = []
    for p in _latest_active_payloads(bronze_arrow, "vin.crm.accounts"):
        acc_rows.append(
            {
                "id": str(p["id"]),
                "display_name": str(p["display_name"]),
                "region": str(p["region"]),
                "segment": str(p["segment"]),
                "status": str(p["status"]),
                "credit_vnd": int(p["credit_vnd"]),
                "updated_at": str(p.get("updated_at", "")),
            }
        )

    ord_rows = []
    for p in _latest_active_payloads(bronze_arrow, "vin.erp.orders"):
        ord_rows.append(
            {
                "id": str(p["id"]),
                "account_id": str(p["account_id"]),
                "amount_vnd": int(p["amount_vnd"]),
                "status": str(p["status"]),
                "updated_at": str(p.get("updated_at", "")),
            }
        )

    req_rows = []
    for p in _latest_active_payloads(bronze_arrow, "vin.erp.credit_requests"):
        req_rows.append(
            {
                "id": str(p["id"]),
                "account_id": str(p["account_id"]),
                "requested_vnd": int(p["requested_vnd"]),
                "reason": str(p["reason"]),
                "status": str(p["status"]),
                "idempotency_key": str(p["idempotency_key"]),
                "updated_at": str(p.get("updated_at", "")),
            }
        )

    return {
        "accounts": pa.Table.from_pylist(acc_rows, schema=ACCOUNTS_SCHEMA)
        if acc_rows
        else ACCOUNTS_SCHEMA.empty_table(),
        "orders": pa.Table.from_pylist(ord_rows, schema=ORDERS_SCHEMA)
        if ord_rows
        else ORDERS_SCHEMA.empty_table(),
        "credit_requests": pa.Table.from_pylist(req_rows, schema=CREDIT_REQUESTS_SCHEMA)
        if req_rows
        else CREDIT_REQUESTS_SCHEMA.empty_table(),
    }


def evaluate_contracts(
    tables: dict[str, pa.Table],
    contract_cfg: dict[str, Any],
    dataset_names: list[str],
) -> tuple[bool, list[dict[str, Any]], list[dict[str, Any]]]:
    """Run ODCS SQL checks using DuckDB; 0 violations = pass."""
    con = duckdb.connect(database=":memory:")
    for name, tbl in tables.items():
        con.register(name, tbl)

    results: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    datasets_cfg = contract_cfg.get("datasets", {})

    for ds_name in dataset_names:
        checks = datasets_cfg.get(ds_name, {}).get("checks", [])
        for chk in checks:
            row = con.execute(chk["sql"]).fetchone()
            violations = int(row[0]) if row else 0
            entry = {
                "dataset": ds_name,
                "check": chk["name"],
                "description": chk.get("description", ""),
                "violations": violations,
                "passed": violations == 0,
            }
            results.append(entry)
            if violations > 0:
                failed.append(entry)

    return len(failed) == 0, results, failed


def _to_arrow(cur: duckdb.DuckDBPyConnection) -> pa.Table:
    if hasattr(cur, "to_arrow_table"):
        return cur.to_arrow_table()
    if hasattr(cur, "fetch_arrow_table"):
        return cur.fetch_arrow_table()
    return cur.arrow().read_all()


def build_gold_tables(
    accounts_arrow: pa.Table,
    orders_arrow: pa.Table,
    requests_arrow: pa.Table,
) -> dict[str, pa.Table]:
    """Build gold/account_facts and gold/region_summary via DuckDB."""
    con = duckdb.connect(database=":memory:")
    con.register("accounts", accounts_arrow)
    con.register("orders", orders_arrow)
    con.register("credit_requests", requests_arrow)

    account_facts = _to_arrow(
        con.execute(
            """
        WITH order_agg AS (
            SELECT
                account_id,
                CAST(COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS INTEGER) AS confirmed_order_count,
                CAST(COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0) AS BIGINT) AS confirmed_total_vnd
            FROM orders
            GROUP BY account_id
        ),
        req_agg AS (
            SELECT
                account_id,
                CAST(COUNT(*) FILTER (WHERE status = 'submitted') AS INTEGER) AS open_credit_requests
            FROM credit_requests
            GROUP BY account_id
        )
        SELECT
            a.id AS account_id,
            a.display_name,
            a.region,
            a.segment,
            a.status,
            CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
            COALESCE(o.confirmed_order_count, 0) AS confirmed_order_count,
            COALESCE(o.confirmed_total_vnd, 0) AS confirmed_total_vnd,
            COALESCE(r.open_credit_requests, 0) AS open_credit_requests
        FROM accounts a
        LEFT JOIN order_agg o ON a.id = o.account_id
        LEFT JOIN req_agg r ON a.id = r.account_id
        ORDER BY a.id
        """
        )
    )

    con.register("account_facts", account_facts)
    region_summary = _to_arrow(
        con.execute(
            """
        SELECT
            region,
            CAST(COUNT(*) AS INTEGER) AS account_count,
            CAST(COALESCE(SUM(credit_vnd), 0) AS BIGINT) AS total_credit_vnd,
            CAST(COALESCE(SUM(confirmed_order_count), 0) AS INTEGER) AS confirmed_order_count,
            CAST(COALESCE(SUM(confirmed_total_vnd), 0) AS BIGINT) AS confirmed_total_vnd,
            CAST(COALESCE(SUM(open_credit_requests), 0) AS INTEGER) AS open_credit_requests
        FROM account_facts
        GROUP BY region
        ORDER BY region
        """
        )
    )

    return {
        "account_facts": account_facts,
        "region_summary": region_summary,
    }


def build_docs_silver_table(docs_bronze_arrow: pa.Table) -> pa.Table:
    if docs_bronze_arrow.num_rows == 0:
        return DOCS_SILVER_SCHEMA.empty_table()
    con = duckdb.connect(database=":memory:")
    con.register("docs_bronze", docs_bronze_arrow)
    silver = _to_arrow(
        con.execute(
            """
        WITH ranked AS (
            SELECT
                doc_id AS id,
                revision,
                title,
                category,
                min_role,
                content,
                ingested_at,
                ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
            FROM docs_bronze
        )
        SELECT id, revision, title, category, min_role, content, ingested_at
        FROM ranked
        WHERE rn = 1
        ORDER BY id
        """
        )
    )
    return silver.cast(DOCS_SILVER_SCHEMA)

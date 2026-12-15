"""Idempotent PostgreSQL seeder for crm.accounts, erp.orders, and erp.credit_requests."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

import psycopg

from data.generator import DEFAULT_SEED, generate_all


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def seed_postgres(data_dir: Path, dsn: str) -> dict[str, int]:
    accounts = _load_jsonl(data_dir / "accounts.jsonl")
    orders = _load_jsonl(data_dir / "orders.jsonl")
    requests = _load_jsonl(data_dir / "credit_requests.jsonl")

    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                VALUES (%(id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                accounts,
            )
            cur.executemany(
                """
                INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at)
                VALUES (%(id)s, %(account_id)s, %(amount_vnd)s, %(status)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                orders,
            )
            cur.executemany(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%(id)s, %(account_id)s, %(requested_vnd)s, %(reason)s, %(status)s, %(idempotency_key)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                requests,
            )
            conn.commit()

            counts: dict[str, int] = {}
            for tbl in ("crm.accounts", "erp.orders", "erp.credit_requests"):
                cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                counts[tbl] = int(cur.fetchone()[0])
    return counts


def build_dsn() -> str:
    host = os.getenv("PG_HOST", "postgres")
    port = os.getenv("PG_PORT", "5432")
    db = os.getenv("PG_DB", "capstone")
    user = os.getenv("PG_ADMIN_USER", "postgres")
    password = os.getenv("PG_ADMIN_PASSWORD", "")
    if not password:
        raise RuntimeError("PG_ADMIN_PASSWORD must be set in environment")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed PostgreSQL idempotently from deterministic dataset.")
    parser.add_argument("--seed", type=int, default=int(os.getenv("DATA_SEED", str(DEFAULT_SEED))))
    parser.add_argument("--data-dir", type=Path, default=Path("data/generated"))
    parser.add_argument("--skip-generate", action="store_true")
    args = parser.parse_args()

    if not args.skip_generate or not (args.data_dir / "accounts.jsonl").exists():
        manifest = generate_all(args.seed, args.data_dir)
        print(f"Generated deterministic dataset seed={manifest['seed']} sha256={manifest['combined_sha256']}")

    counts = seed_postgres(args.data_dir, build_dsn())
    print("Seeded Postgres counts:", json.dumps(counts))


if __name__ == "__main__":
    main()

"""PostgreSQL-backed credit request writer for the production MCP Actions service.

The caller supplies an existing psycopg connection from the service pool. The
unique constraint is enforced by the schema, while the transaction makes the
insert/replay decision safe under concurrent requests.
"""
from __future__ import annotations

import hashlib
import re
from typing import Any

KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{8,80}$")


def create_credit_request(conn: Any, account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> dict[str, Any]:
    if not re.fullmatch(r"C-[0-9]+", account_id):
        raise ValueError("invalid account_id")
    if not 0 < requested_vnd <= 5_000_000_000:
        raise ValueError("requested_vnd must be between 1 and 5000000000")
    if not reason or len(reason) > 2000 or not KEY_RE.fullmatch(idempotency_key):
        raise ValueError("invalid reason or idempotency_key")
    request_id = "R-" + str(int(hashlib.sha256(idempotency_key.encode()).hexdigest()[:15], 16))
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM crm.accounts WHERE id = %s", (account_id,))
            if cur.fetchone() is None:
                raise ValueError("account not found")
            cur.execute("INSERT INTO erp.credit_requests(id, account_id, requested_vnd, reason, status, idempotency_key) VALUES (%s,%s,%s,%s,'submitted',%s) ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, status", (request_id, account_id, requested_vnd, reason, idempotency_key))
            inserted = cur.fetchone()
            if inserted:
                conn.commit()
                return {"request_id": inserted[0], "status": inserted[1], "created": True, "idempotent_replay": False}
            cur.execute("SELECT id, status, account_id, requested_vnd, reason FROM erp.credit_requests WHERE idempotency_key = %s", (idempotency_key,))
            existing = cur.fetchone()
            if not existing:
                raise RuntimeError("idempotency conflict row was not visible")
            if existing[2:] != (account_id, requested_vnd, reason):
                raise ValueError("idempotency key conflicts with the original request")
            conn.commit()
            return {"request_id": existing[0], "status": existing[1], "created": False, "idempotent_replay": True}
    except Exception:
        conn.rollback()
        raise

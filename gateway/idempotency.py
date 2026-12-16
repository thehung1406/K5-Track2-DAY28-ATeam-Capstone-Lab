from __future__ import annotations

import hashlib
import re
import sqlite3
from dataclasses import dataclass

KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{8,80}$")


@dataclass(frozen=True)
class CreditResult:
    request_id: str
    status: str
    created: bool
    idempotent_replay: bool


class CreditRequestStore:
    """Small DB adapter; production wiring can point this at Postgres."""
    def __init__(self, connection: sqlite3.Connection) -> None:
        self.db = connection
        self.db.execute("CREATE TABLE IF NOT EXISTS credit_requests (request_id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE NOT NULL, account_id TEXT NOT NULL, requested_vnd INTEGER NOT NULL, reason TEXT NOT NULL, status TEXT NOT NULL)")
        self.db.commit()

    def create(self, account_id: str, requested_vnd: int, reason: str, idempotency_key: str, account_exists: bool = True) -> CreditResult:
        if not account_exists:
            raise ValueError("account not found")
        if requested_vnd <= 0 or requested_vnd > 5_000_000_000:
            raise ValueError("requested_vnd must be between 1 and 5000000000")
        if not reason or len(reason) > 2000 or not KEY_RE.fullmatch(idempotency_key):
            raise ValueError("invalid reason or idempotency_key")
        request_id = "R-" + str(int(hashlib.sha256(idempotency_key.encode()).hexdigest()[:15], 16))
        row = self.db.execute("SELECT request_id, status FROM credit_requests WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
        if row:
            return CreditResult(row[0], row[1], False, True)
        self.db.execute("INSERT INTO credit_requests(request_id,idempotency_key,account_id,requested_vnd,reason,status) VALUES (?,?,?,?,?,?)", (request_id, idempotency_key, account_id, requested_vnd, reason, "submitted"))
        self.db.commit()
        return CreditResult(request_id, "submitted", True, False)

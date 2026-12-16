from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any, Mapping

import jwt

ISSUER = "vin-day28"
ALGORITHM = "HS256"
ROLES = frozenset({"viewer", "analyst", "admin", "research"})


class AuthError(ValueError):
    def __init__(self, code: str, message: str = "Unauthorized") -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Claims:
    sub: str
    role: str
    iat: int
    exp: int


def issue_token(subject: str, role: str, ttl_seconds: int = 900, secret: str | None = None) -> str:
    if not subject or len(subject) > 200:
        raise AuthError("invalid_subject", "subject is required")
    if role not in ROLES:
        raise AuthError("invalid_role", "unsupported role")
    if ttl_seconds <= 0:
        raise AuthError("invalid_ttl", "ttl must be positive")
    now = int(time.time())
    key = secret or os.environ.get("JWT_SECRET")
    if not key:
        raise AuthError("missing_secret", "JWT_SECRET is not configured")
    return jwt.encode({"iss": ISSUER, "sub": subject, "role": role, "iat": now, "exp": now + ttl_seconds}, key, algorithm=ALGORITHM)


def verify_token(token: str, secret: str | None = None, now: int | None = None) -> Claims:
    key = secret or os.environ.get("JWT_SECRET")
    if not key:
        raise AuthError("missing_secret", "JWT_SECRET is not configured")
    if not token:
        raise AuthError("missing_token")
    try:
        payload: Mapping[str, Any] = jwt.decode(
            token, key, algorithms=[ALGORITHM], issuer=ISSUER,
            options={"require": ["sub", "role", "iat", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AuthError("expired_token") from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError("invalid_token") from exc
    if now is not None and int(payload["exp"]) <= now:
        raise AuthError("expired_token")
    sub, role = payload.get("sub"), payload.get("role")
    if not isinstance(sub, str) or not sub or role not in ROLES:
        raise AuthError("invalid_claims")
    return Claims(sub=sub, role=role, iat=int(payload["iat"]), exp=int(payload["exp"]))


def bearer_token(header: str | None) -> str:
    if not header or not header.startswith("Bearer "):
        raise AuthError("missing_token")
    token = header[7:].strip()
    if not token:
        raise AuthError("missing_token")
    return token

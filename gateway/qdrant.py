from __future__ import annotations

import hashlib

from shared.rbac import qdrant_filter

COLLECTION = "docs"
VECTOR_SIZE = 384


def point_id(doc_id: str) -> str:
    return hashlib.sha256(doc_id.encode("utf-8")).hexdigest()[:32]


def collection_config() -> dict:
    return {"vectors": {"size": VECTOR_SIZE, "distance": "Cosine"}, "payload_indexes": ["doc_id", "category", "min_role"]}


def search_request(role: str, vector: list[float], top_k: int = 4, category: str | None = None) -> dict:
    if len(vector) != VECTOR_SIZE:
        raise ValueError("embedding dimension must be 384")
    if not 1 <= top_k <= 20:
        raise ValueError("top_k must be between 1 and 20")
    return {"vector": vector, "limit": top_k, "with_payload": True, "filter": qdrant_filter(role, category)}

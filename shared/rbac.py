from __future__ import annotations

ROLE_RANK = {"viewer": 0, "research": 0, "analyst": 1, "admin": 2}
TOOL_ROLES = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
}


def allowed_document_roles(role: str) -> set[str]:
    rank = ROLE_RANK.get(role, -1)
    return {name for name, value in (("viewer", 0), ("analyst", 1), ("admin", 2)) if value <= rank}


def qdrant_filter(role: str, category: str | None = None) -> dict:
    must = [{"key": "min_role", "match": {"any": sorted(allowed_document_roles(role))}}]
    if category:
        must.append({"key": "category", "match": {"value": category}})
    return {"must": must}


def require_tool(role: str, tool: str) -> None:
    if tool not in TOOL_ROLES:
        raise PermissionError("unknown tool")
    if role not in TOOL_ROLES[tool]:
        raise PermissionError(f"role {role} is not allowed to call {tool}")

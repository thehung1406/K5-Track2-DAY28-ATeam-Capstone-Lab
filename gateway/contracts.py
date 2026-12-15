from __future__ import annotations

TOOLS = {
    "mcp-data": ["describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage"],
    "mcp-knowledge": ["search_documents", "get_document"],
    "mcp-actions": ["create_credit_request"],
}


def tools_list(server: str) -> dict:
    return {"tools": [{"name": name, "description": f"Member C tool {name}", "inputSchema": {"type": "object"}} for name in TOOLS[server]]}

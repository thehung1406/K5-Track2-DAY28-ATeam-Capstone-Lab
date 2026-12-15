from __future__ import annotations

import os
from typing import Any

from fastapi import FastAPI, Header, HTTPException

from gateway.contracts import TOOLS, tools_list
from shared.auth import AuthError, bearer_token, verify_token
from shared.rbac import require_tool


def create_app(server: str) -> FastAPI:
    if server not in TOOLS:
        raise ValueError(f"unknown server {server}")
    app = FastAPI(title=server)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": server}

    @app.get("/metrics")
    @app.get("/metrics/")
    def metrics() -> str:
        return "# HELP mcp_tool_calls_total MCP tool calls\n# TYPE mcp_tool_calls_total counter\nmcp_tool_calls_total 0\n"

    @app.post("/mcp")
    def mcp(body: dict[str, Any], authorization: str | None = Header(default=None)) -> dict[str, Any]:
        try:
            claims = verify_token(bearer_token(authorization), secret=os.environ.get("JWT_SECRET"))
        except AuthError as exc:
            raise HTTPException(status_code=401, detail=exc.code) from exc
        method = body.get("method")
        if method in {"initialize", "tools/list"}:
            return {"jsonrpc": "2.0", "id": body.get("id"), "result": tools_list(server) if method == "tools/list" else {"protocolVersion": "2025-03-26", "serverInfo": {"name": server}}}
        if method != "tools/call":
            raise HTTPException(status_code=400, detail="unsupported method")
        params = body.get("params") or {}
        tool = params.get("name")
        try:
            require_tool(claims.role, tool)
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail="forbidden") from exc
        return {"jsonrpc": "2.0", "id": body.get("id"), "result": {"content": [{"type": "text", "text": f"tool {tool} authorized"}]}}

    return app

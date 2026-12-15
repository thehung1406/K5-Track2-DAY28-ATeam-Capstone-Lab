from __future__ import annotations

import os
from mcp.server.fastmcp import FastMCP, Context

from shared.auth import bearer_token, verify_token
from shared.rbac import require_tool


def build_server(name: str) -> FastMCP:
    server = FastMCP(name, stateless_http=True, json_response=True)
    return server


def authorize(authorization: str | None, tool: str):
    claims = verify_token(bearer_token(authorization), secret=os.environ["JWT_SECRET"])
    require_tool(claims.role, tool)
    return claims

def authorize_context(ctx: Context, tool: str):
    request = getattr(getattr(ctx, "request_context", None), "request", None)
    headers = getattr(request, "headers", {}) or {}
    return authorize(headers.get("authorization"), tool)

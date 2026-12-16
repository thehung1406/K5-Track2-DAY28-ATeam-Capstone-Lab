"""Serve a Gateway FastMCP application with the lab's HTTP probes."""
import runpy
import sys
import time
from collections import Counter

import uvicorn
from mcp.server.fastmcp.exceptions import ToolError
from shared.auth import AuthError, bearer_token, verify_token
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Route


def instrument(server):
    started = time.monotonic()
    calls = Counter()
    denied = Counter()

    async def counted_call(name, arguments):
        # Restrict labels to tools registered by this service.
        known = {tool.name for tool in await server.list_tools()}
        calls[name if name in known else "unknown"] += 1
        try:
            return await server.call_tool(name, arguments)
        except ToolError as exc:
            if name in known and isinstance(exc.__cause__, PermissionError):
                request = server.get_context().request_context.request
                try:
                    claims = verify_token(bearer_token(request.headers.get("authorization")))
                except AuthError:
                    pass
                else:
                    denied[(name, claims.role)] += 1
            raise

    # FastMCP 1.9.4 registers its dispatcher through this low-level SDK decorator.
    server._mcp_server.call_tool()(counted_call)
    app = server.streamable_http_app()

    async def health(request):
        return JSONResponse({"status": "ok"})

    async def metrics(request):
        samples = [
            "# TYPE day28_mcp_uptime_seconds gauge",
            f"day28_mcp_uptime_seconds {time.monotonic() - started:.3f}",
            "# TYPE day28_mcp_tool_calls_total counter",
        ]
        samples.extend(f'day28_mcp_tool_calls_total{{tool="{name}"}} {count}'
                       for name, count in sorted(calls.items()))
        samples.append("# TYPE day28_mcp_tool_denied_total counter")
        samples.extend(f'day28_mcp_tool_denied_total{{tool="{name}",role="{role}"}} {count}'
                       for (name, role), count in sorted(denied.items()))
        return PlainTextResponse("\n".join(samples) + "\n", media_type="text/plain; version=0.0.4")

    app.routes.extend([Route("/health", health), Route("/metrics", metrics)])

    return app


if __name__ == "__main__":
    server = runpy.run_path(sys.argv[1])["mcp"]
    uvicorn.run(instrument(server), host="0.0.0.0", port=8000)

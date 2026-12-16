import os, psycopg, uvicorn
from gateway.mcp_runtime import authorize_context, build_server
from mcp.server.fastmcp import Context
from gateway.postgres import create_credit_request
mcp = build_server("mcp-actions")
@mcp.tool(name="create_credit_request")
def create_credit_request_tool(ctx: Context, account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> dict:
    """Create an idempotent credit request after validating account and amount."""
    authorize_context(ctx, "create_credit_request")
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn: return create_credit_request(conn, account_id, requested_vnd, reason, idempotency_key)
if __name__ == "__main__":
    uvicorn.run(mcp.streamable_http_app(), host="0.0.0.0", port=8000)

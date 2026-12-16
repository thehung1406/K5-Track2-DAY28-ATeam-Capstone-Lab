import os
import uvicorn
import httpx
import psycopg
from gateway.mcp_runtime import authorize_context, build_server
from gateway.pipeline_contract import account_facts, region_summary, validate_gold_request
from mcp.server.fastmcp import Context

mcp = build_server("mcp-data")

def db(): return psycopg.connect(os.environ["DATABASE_URL"])
def pipeline_get(path: str, params: dict | None = None) -> dict:
    response = httpx.get(os.getenv("PIPELINE_URL", "http://pipeline:8000").rstrip("/") + path, params=params, headers={"Authorization": "Bearer " + os.environ["PIPELINE_TOKEN"]}, timeout=30)
    response.raise_for_status()
    return response.json()

@mcp.tool()
def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Describe an available CRM/ERP dataset for read-only callers."""
    authorize_context(ctx, "describe_dataset")
    return {"dataset": name or "crm/erp/serving", "source": "postgresql"}

@mcp.tool()
def read_crm(ctx: Context, account_id: str | None = None, region: str | None = None, segment: str | None = None, limit: int = 20) -> list[dict]:
    """Read bounded CRM account rows with optional filters."""
    authorize_context(ctx, "read_crm"); limit = max(1, min(limit, 100))
    clauses, args = [], []
    if account_id: clauses.append("id = %s"); args.append(account_id)
    if region: clauses.append("region = %s"); args.append(region)
    if segment: clauses.append("segment = %s"); args.append(segment)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with db() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT id, display_name, region, segment, status, credit_vnd FROM crm.accounts{where} LIMIT %s", (*args, limit))
        return [dict(zip(("id","display_name","region","segment","status","credit_vnd"), row)) for row in cur.fetchall()]

@mcp.tool()
def read_erp(ctx: Context, account_id: str | None = None, kind: str = "orders", status: str | None = None, limit: int = 20) -> list[dict]:
    """Read bounded ERP orders or credit-request rows."""
    authorize_context(ctx, "read_erp")
    if kind not in {"orders", "credit_requests"}: raise ValueError("invalid kind")
    table = "erp.orders" if kind == "orders" else "erp.credit_requests"
    columns = "id, account_id, amount_vnd, status" if kind == "orders" else "id, account_id, requested_vnd, status, reason"
    clauses, args = [], []
    if account_id: clauses.append("account_id = %s"); args.append(account_id)
    if status: clauses.append("status = %s"); args.append(status)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with db() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT {columns} FROM {table}{where} LIMIT %s", (*args, max(1, min(limit, 100))))
        return [dict(zip(columns.replace(" ", "").split(","), row)) for row in cur.fetchall()]

@mcp.tool()
def query_gold(ctx: Context, view: str = "account_facts", account_id: str | None = None) -> list[dict]:
    """Read published Gold data and preserve its authoritative gold_version."""
    authorize_context(ctx, "query_gold")
    validate_gold_request(view, account_id)
    if view == "account_facts":
        return account_facts(pipeline_get(f"/facts/{account_id}"))
    return region_summary(pipeline_get("/gold/region_summary"))

@mcp.tool()
def get_lineage(ctx: Context, limit: int = 20) -> list[dict]:
    """Read a bounded list of recent Pipeline lineage events."""
    authorize_context(ctx, "get_lineage")
    if not 1 <= limit <= 200: raise ValueError("limit must be between 1 and 200")
    return pipeline_get("/lineage/events", {"limit": limit}).get("events", [])

if __name__ == "__main__":
    uvicorn.run(mcp.streamable_http_app(), host="0.0.0.0", port=8000)

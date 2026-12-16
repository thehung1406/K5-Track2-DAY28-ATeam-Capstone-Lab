import os, httpx, uvicorn
from qdrant_client import QdrantClient
from gateway.mcp_runtime import authorize_context, build_server
from shared.rbac import allowed_document_roles
from mcp.server.fastmcp import Context
from gateway.qdrant import search_request

mcp = build_server("mcp-knowledge")
def qclient(): return QdrantClient(url=os.environ.get("QDRANT_URL", "http://qdrant:6333"), api_key=os.environ["QDRANT_API_KEY"])

@mcp.tool()
def search_documents(ctx: Context, query: str, top_k: int = 4, category: str | None = None) -> list[dict]:
    """Retrieve policy documents using a Qdrant role filter applied in the query."""
    claims = authorize_context(ctx, "search_documents")
    if not query or len(query) > 2000: raise ValueError("query is required and must be <= 2000 characters")
    response = httpx.post(os.environ.get("LITELLM_URL", "http://litellm:4000") + "/v1/embeddings", headers={"Authorization": "Bearer " + os.environ["LITELLM_API_KEY"]}, json={"model":"embed","input":[query]}, timeout=60)
    response.raise_for_status(); vector = response.json()["data"][0]["embedding"]
    req = search_request(claims.role, vector, top_k, category)
    hits = qclient().query_points(collection_name=os.environ.get("QDRANT_COLLECTION", "docs"), query=req["vector"], query_filter=req["filter"], limit=req["limit"], with_payload=True).points
    return [hit.payload for hit in hits]

@mcp.tool()
def get_document(ctx: Context, doc_id: str) -> dict:
    """Retrieve one policy document subject to the caller's visibility filter."""
    claims = authorize_context(ctx, "get_document")
    result = qclient().scroll(collection_name=os.environ.get("QDRANT_COLLECTION", "docs"), scroll_filter={"must":[{"key":"doc_id","match":{"value":doc_id}},{"key":"min_role","match":{"any":sorted(allowed_document_roles(claims.role))}}]}, limit=1, with_payload=True)[0]
    if not result: raise ValueError("document not found")
    return result[0].payload

if __name__ == "__main__":
    uvicorn.run(mcp.streamable_http_app(), host="0.0.0.0", port=8000)

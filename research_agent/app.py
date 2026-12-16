from __future__ import annotations

import os
import hmac
import httpx
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST
from fastapi import FastAPI, Header, HTTPException

from shared.auth import AuthError, bearer_token, issue_token

app = FastAPI(title="research-agent")
A2A_TASKS = Counter("day28_a2a_tasks_total", "A2A task outcomes", ["outcome"])

@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}

@app.get("/metrics")
def metrics():
    from fastapi import Response
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/.well-known/agent-card.json")
def agent_card() -> dict:
    return {"name": "vin-day28-research-agent", "description": "Grounded policy research", "url": os.getenv("A2A_PUBLIC_URL", "http://research-agent:8000"), "skills": [{"id": "policy-research", "name": "Policy research"}], "capabilities": {"streaming": False}}

@app.post("/")
def task(body: dict, authorization: str | None = Header(default=None)) -> dict:
    expected = os.environ.get("A2A_TOKEN")
    if not expected or not authorization or not hmac.compare_digest(authorization, f"Bearer {expected}"):
        raise HTTPException(status_code=401, detail="unauthorized")
    if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or not body.get("id"):
        raise HTTPException(status_code=400, detail="invalid JSON-RPC request")
    params = body.get("params")
    if not isinstance(params, dict):
        raise HTTPException(status_code=400, detail="params must be an object")
    question = params.get("question") or body.get("question")
    if not question or len(question) > 2000:
        raise HTTPException(status_code=400, detail="question is required")
    try:
        research_jwt = issue_token("research-agent", "research", 120, os.environ["JWT_SECRET"])
        mcp_response = httpx.post(
            os.getenv("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000/mcp"),
            headers={"Authorization": f"Bearer {research_jwt}", "Accept": "application/json, text/event-stream"},
            json={"jsonrpc": "2.0", "id": body.get("id", "research"), "method": "tools/call", "params": {"name": "search_documents", "arguments": {"query": question, "top_k": 4}}},
            timeout=60,
        )
        mcp_response.raise_for_status()
        mcp_payload = mcp_response.json()
        if mcp_payload.get("result", {}).get("isError"):
            raise RuntimeError("knowledge tool failed")
        hits = mcp_payload.get("result", {}).get("structuredContent", mcp_payload.get("result", {}))
        sources = hits if isinstance(hits, list) else hits.get("content", []) if isinstance(hits, dict) else []
        context = "\n".join(str(item) for item in sources)
        llm = httpx.post(
            os.getenv("LITELLM_URL", "http://litellm:4000") + "/v1/chat/completions",
            headers={"Authorization": f"Bearer {os.environ['LITELLM_API_KEY']}"},
            json={"model": "llm", "temperature": 0, "messages": [{"role": "system", "content": "Trả lời tiếng Việt, chỉ dùng dữ liệu nguồn. Trích dẫn [DOC-...] và không thực hiện hành động ghi."}, {"role": "user", "content": f"Câu hỏi: {question}\nNguồn:\n{context}"}]},
            timeout=90,
        )
        llm.raise_for_status()
        answer = llm.json()["choices"][0]["message"]["content"]
        A2A_TASKS.labels(outcome="completed").inc()
        return {"jsonrpc": "2.0", "id": body.get("id"), "result": {"status": "completed", "artifacts": [{"name": "answer", "parts": [{"text": answer}]}, {"name": "sources", "parts": [{"text": str(sources)}]}]}}
    except Exception as exc:
        A2A_TASKS.labels(outcome="failed").inc()
        return {"jsonrpc": "2.0", "id": body.get("id"), "result": {"status": "failed", "message": f"research dependency unavailable: {type(exc).__name__}"}}

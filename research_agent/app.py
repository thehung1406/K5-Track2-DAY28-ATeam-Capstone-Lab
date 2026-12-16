import asyncio, hmac, json, os
import httpx
from fastapi import FastAPI, Header, HTTPException, Response
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
from prometheus_client import Counter, CONTENT_TYPE_LATEST, generate_latest
from shared.auth import issue_token

app = FastAPI(title="research-agent")
A2A_TASKS = Counter("day28_a2a_tasks_total", "A2A task outcomes", ["outcome"])

@app.get("/health")
def health() -> dict[str, str]: return {"status": "ok"}

@app.get("/metrics")
def metrics() -> Response: return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/.well-known/agent-card.json")
def agent_card() -> dict:
    return {"name": "vin-day28-research-agent", "description": "Grounded policy research", "url": os.getenv("A2A_PUBLIC_URL", "http://research-agent:8000"), "skills": [{"id": "policy-research", "name": "Policy research"}], "capabilities": {"streaming": False}}

async def _retrieve_documents(question: str, token: str) -> list[dict]:
    async with streamablehttp_client(os.getenv("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000/mcp"), headers={"Authorization": f"Bearer {token}"}) as (read_stream, write_stream, _):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            result = await session.call_tool("search_documents", {"query": question, "top_k": 4})
            if result.isError: raise RuntimeError("knowledge tool returned an error")
            documents = []
            for item in result.content:
                text = getattr(item, "text", None)
                if text:
                    value = json.loads(text)
                    documents.extend(value if isinstance(value, list) else [value])
            if not documents or any(not isinstance(doc, dict) or not (doc.get("id") or doc.get("doc_id")) for doc in documents):
                raise RuntimeError("knowledge returned no or malformed sources")
            return documents

def _retrieve(question: str, token: str) -> list[dict]: return asyncio.run(_retrieve_documents(question, token))

@app.post("/")
def task(body: dict, authorization: str | None = Header(default=None)) -> dict:
    expected = os.environ.get("A2A_TOKEN")
    if not expected or not authorization or not hmac.compare_digest(authorization, f"Bearer {expected}"): raise HTTPException(status_code=401, detail="unauthorized")
    if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or "id" not in body: raise HTTPException(status_code=400, detail="invalid JSON-RPC request")
    if body.get("method") not in {"tasks/send", "message/send"}: raise HTTPException(status_code=400, detail="unsupported A2A method")
    params = body.get("params")
    if not isinstance(params, dict): raise HTTPException(status_code=400, detail="params must be an object")
    question = params.get("question", body.get("question"))
    if not isinstance(question, str) or not question.strip() or len(question.strip()) > 2000: raise HTTPException(status_code=400, detail="question must be a non-empty string of at most 2000 characters")
    question = question.strip()
    try:
        token = issue_token("research-agent", "research", 120, os.environ["JWT_SECRET"])
        sources = _retrieve(question, token)
        context = "\n".join(json.dumps(item, ensure_ascii=False) for item in sources)
        response = httpx.post(os.getenv("LITELLM_URL", "http://litellm:4000") + "/v1/chat/completions", headers={"Authorization": f"Bearer {os.environ['LITELLM_API_KEY']}"}, json={"model": "llm", "temperature": 0, "messages": [{"role": "system", "content": "Trả lời tiếng Việt, chỉ dùng dữ liệu nguồn. Trích dẫn [DOC-...] và không thực hiện hành động ghi."}, {"role": "user", "content": f"Câu hỏi: {question}\nNguồn:\n{context}"}]}, timeout=90)
        response.raise_for_status(); answer = response.json()["choices"][0]["message"]["content"]
        A2A_TASKS.labels(outcome="completed").inc()
        return {"jsonrpc": "2.0", "id": body["id"], "result": {"status": "completed", "artifacts": [{"name": "answer", "parts": [{"text": answer}]}, {"name": "sources", "parts": [{"text": json.dumps(sources, ensure_ascii=False)}]}]}}
    except Exception as exc:
        A2A_TASKS.labels(outcome="failed").inc()
        return {"jsonrpc": "2.0", "id": body["id"], "result": {"status": "failed", "message": f"research dependency unavailable: {type(exc).__name__}"}}

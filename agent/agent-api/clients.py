"""Clients for MCP servers (via LiteLLM proxy or direct), sandbox-runner, A2A, and Langfuse."""

from __future__ import annotations

import base64
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

MCP_TOOL_SERVER: dict[str, str] = {
    "describe_dataset": "mcp_data",
    "read_crm": "mcp_data",
    "read_erp": "mcp_data",
    "query_gold": "mcp_data",
    "get_lineage": "mcp_data",
    "search_documents": "mcp_knowledge",
    "get_document": "mcp_knowledge",
    "create_credit_request": "mcp_actions",
}

ALL_TOOL_ROLES: dict[str, set[str]] = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}

# Cache of short tool name -> proxied tool name exposed by LiteLLM /mcp.
_PROXY_TOOL_MAP: dict[str, str] = {}


def _direct_mcp_url(server_key: str) -> str:
    defaults = {
        "mcp_data": ("MCP_DATA_URL", "http://mcp-data:8000/mcp"),
        "mcp_knowledge": ("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000/mcp"),
        "mcp_actions": ("MCP_ACTIONS_URL", "http://mcp-actions:8000/mcp"),
    }
    env_name, default = defaults[server_key]
    return os.getenv(env_name, default)


def _parse_mcp_result(result: Any) -> Any:
    texts: list[str] = []
    for item in getattr(result, "content", []) or []:
        text = getattr(item, "text", None)
        if text is not None:
            texts.append(text)
    combined = "\n".join(texts).strip()
    if getattr(result, "isError", False):
        lower = combined.lower()
        if any(tok in lower for tok in ("not allowed", "unauthorized", "permission", "forbidden", "403")):
            raise PermissionError(combined or "MCP tool permission denied")
        raise RuntimeError(combined or "MCP tool execution error")
    if not texts:
        return []
    if len(texts) == 1:
        try:
            return json.loads(texts[0])
        except json.JSONDecodeError:
            return texts[0]
    parsed: list[Any] = []
    for text in texts:
        try:
            parsed.append(json.loads(text))
        except json.JSONDecodeError:
            parsed.append(text)
    return parsed


def _resolve_short_name(remote_name: str) -> str | None:
    if remote_name in MCP_TOOL_SERVER:
        return remote_name
    for sep in ("-", "__", "/", ":"):
        if sep in remote_name:
            tail = remote_name.rsplit(sep, 1)[-1]
            if tail in MCP_TOOL_SERVER:
                return tail
    return None


def _unwrap_exception(exc: BaseException) -> BaseException:
    while isinstance(exc, BaseExceptionGroup) and exc.exceptions:
        exc = exc.exceptions[0]
    return exc


async def _call_mcp_via_proxy(tool_name: str, args: dict[str, Any], user_jwt: str) -> Any:
    mcp_url = os.getenv("MCP_URL", "").strip()
    litellm_key = os.getenv("LITELLM_API_KEY", "").strip()
    server_key = MCP_TOOL_SERVER[tool_name]
    headers = {
        "Authorization": f"Bearer {litellm_key}",
        f"x-mcp-{server_key}-authorization": f"Bearer {user_jwt}",
    }
    try:
        async with streamablehttp_client(mcp_url, headers=headers) as (read_s, write_s, _):
            async with ClientSession(read_s, write_s) as session:
                await session.initialize()
                remote_name = _PROXY_TOOL_MAP.get(tool_name)
                if not remote_name:
                    listed = await session.list_tools()
                    for tool in listed.tools:
                        short = _resolve_short_name(tool.name)
                        if short:
                            _PROXY_TOOL_MAP[short] = tool.name
                    remote_name = _PROXY_TOOL_MAP.get(tool_name)
                if not remote_name:
                    raise RuntimeError(f"Tool {tool_name} not exposed by LiteLLM MCP proxy")
                result = await session.call_tool(remote_name, args)
    except BaseException as exc:
        root = _unwrap_exception(exc)
        if isinstance(root, httpx.HTTPStatusError) and root.response.status_code in (401, 403):
            raise PermissionError(f"MCP proxy rejected request: HTTP {root.response.status_code}") from root
        if isinstance(root, (PermissionError, RuntimeError)):
            raise root
        raise RuntimeError(f"MCP proxy transport error: {type(root).__name__}: {root}") from root
    return _parse_mcp_result(result)


async def _call_mcp_direct(tool_name: str, args: dict[str, Any], user_jwt: str) -> Any:
    server_key = MCP_TOOL_SERVER[tool_name]
    url = _direct_mcp_url(server_key)
    headers = {"Authorization": f"Bearer {user_jwt}"}
    try:
        async with streamablehttp_client(url, headers=headers) as (read_s, write_s, _):
            async with ClientSession(read_s, write_s) as session:
                await session.initialize()
                result = await session.call_tool(tool_name, args)
    except BaseException as exc:
        root = _unwrap_exception(exc)
        if isinstance(root, httpx.HTTPStatusError) and root.response.status_code in (401, 403):
            raise PermissionError(f"MCP server rejected request: HTTP {root.response.status_code}") from root
        if isinstance(root, (PermissionError, RuntimeError)):
            raise root
        raise RuntimeError(f"MCP direct transport error: {type(root).__name__}: {root}") from root
    return _parse_mcp_result(result)


async def call_mcp_tool(tool_name: str, args: dict[str, Any], user_jwt: str) -> Any:
    """Invoke an MCP tool strictly via LiteLLM /mcp proxy when configured (no silent fallback)."""
    clean_args = {k: v for k, v in args.items() if v is not None}
    mcp_url = os.getenv("MCP_URL", "").strip()
    if mcp_url:
        if not os.getenv("LITELLM_API_KEY", "").strip():
            raise RuntimeError("LITELLM_API_KEY is required when MCP_URL is configured")
        return await _call_mcp_via_proxy(tool_name, clean_args, user_jwt)
    return await _call_mcp_direct(tool_name, clean_args, user_jwt)


async def call_sandbox_run(code: str) -> dict[str, Any]:
    base = os.getenv("SANDBOX_URL", "http://sandbox-runner:8000").rstrip("/")
    token = os.environ["SANDBOX_TOKEN"]
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(
            f"{base}/run",
            headers={"Authorization": f"Bearer {token}"},
            json={"code": code},
        )
        if resp.status_code >= 400:
            raise RuntimeError(f"sandbox-runner HTTP {resp.status_code}: {resp.text[:300]}")
        return resp.json()


async def call_sandbox_probe() -> dict[str, str]:
    base = os.getenv("SANDBOX_URL", "http://sandbox-runner:8000").rstrip("/")
    token = os.environ["SANDBOX_TOKEN"]
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.get(
            f"{base}/probe",
            headers={"Authorization": f"Bearer {token}"},
        )
        resp.raise_for_status()
        return resp.json()


async def call_research_agent(question: str) -> dict[str, Any]:
    base = os.getenv("A2A_URL", os.getenv("A2A_PUBLIC_URL", "http://research-agent:8000")).rstrip("/")
    token = os.environ["A2A_TOKEN"]
    payload = {
        "jsonrpc": "2.0",
        "id": uuid.uuid4().hex,
        "method": "tasks/send",
        "params": {"question": question},
    }
    async with httpx.AsyncClient(timeout=120.0) as client:
        resp = await client.post(
            f"{base}/",
            headers={"Authorization": f"Bearer {token}"},
            json=payload,
        )
        if resp.status_code >= 400:
            raise RuntimeError(f"research-agent HTTP {resp.status_code}: {resp.text[:300]}")
        data = resp.json()
    result = data.get("result") or {}
    if result.get("status") != "completed":
        raise RuntimeError(result.get("message") or "research-agent failed")
    answer = ""
    sources: list[Any] = []
    for artifact in result.get("artifacts") or []:
        parts = artifact.get("parts") or []
        text = parts[0].get("text", "") if parts else ""
        if artifact.get("name") == "answer":
            answer = text
        elif artifact.get("name") == "sources":
            try:
                sources = json.loads(text)
            except json.JSONDecodeError:
                sources = []
    return {"status": "completed", "answer": answer, "sources": sources}


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def emit_langfuse_trace(
    trace_id: str,
    session_id: str,
    user_id: str,
    input_payload: dict[str, Any],
    output_payload: dict[str, Any],
    spans: list[dict[str, Any]],
) -> None:
    """Send trace 'agent-chat' and tool spans directly to Langfuse public ingestion API."""
    host = os.getenv("LANGFUSE_HOST", "").rstrip("/")
    pub = os.getenv("LANGFUSE_PUBLIC_KEY", "")
    sec = os.getenv("LANGFUSE_SECRET_KEY", "")
    if not (host and pub and sec):
        return

    now = utc_iso()
    batch: list[dict[str, Any]] = [
        {
            "id": str(uuid.uuid4()),
            "timestamp": now,
            "type": "trace-create",
            "body": {
                "id": trace_id,
                "timestamp": now,
                "name": "agent-chat",
                "userId": user_id,
                "sessionId": session_id,
                "input": input_payload,
                "output": output_payload,
            },
        }
    ]
    for sp in spans:
        batch.append(
            {
                "id": str(uuid.uuid4()),
                "timestamp": sp["end_time"],
                "type": "span-create",
                "body": {
                    "id": sp["id"],
                    "traceId": trace_id,
                    "name": sp["name"],
                    "startTime": sp["start_time"],
                    "endTime": sp["end_time"],
                    "input": sp.get("input"),
                    "output": sp.get("output"),
                    "metadata": sp.get("metadata") or {"kind": "tool"},
                },
            }
        )

    auth = base64.b64encode(f"{pub}:{sec}".encode("utf-8")).decode("ascii")
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            await client.post(
                f"{host}/api/public/ingestion",
                headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
                json={"batch": batch},
            )
    except Exception:
        # Tracing is best-effort and must never fail user chat requests.
        pass

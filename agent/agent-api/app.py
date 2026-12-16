"""FastAPI service for Capstone Day 28 Agent API."""

from __future__ import annotations

import hmac
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from agent_graph import _extract_text, has_pending_interrupt, run_agent_turn
from clients import (
    ALL_TOOL_ROLES,
    MCP_TOOL_SERVER,
    call_mcp_tool,
    call_research_agent,
    call_sandbox_probe,
    call_sandbox_run,
    emit_langfuse_trace,
)
from shared.auth import AuthError, Claims, bearer_token, issue_token, verify_token

AGENT_CHATS_TOTAL = Counter(
    "day28_agent_chats_total",
    "Total chat requests handled by agent-api",
    ["outcome"],
)
AGENT_CHAT_SECONDS = Histogram(
    "day28_agent_chat_seconds",
    "Latency of agent-api chat and resume requests in seconds",
    buckets=(0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 40.0, 80.0, 120.0),
)
AGENT_TOOL_DENIED = Counter(
    "day28_agent_tool_denied_total",
    "Total denied tool invocations by tool and role",
    ["tool", "role"],
)
AGENT_TOOL_CALLS = Counter(
    "day28_agent_tool_calls_total",
    "Total allowed tool invocations by short tool name",
    ["tool"],
)


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=100)
    password: str = Field(..., min_length=1, max_length=200)


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=8000)
    thread_id: str | None = Field(default=None, max_length=128)


class ResumeRequest(BaseModel):
    thread_id: str = Field(..., min_length=1, max_length=128)
    approve: bool


class ToolCallRequest(BaseModel):
    tool: str = Field(..., min_length=1, max_length=100)
    args: dict[str, Any] = Field(default_factory=dict)


@asynccontextmanager
async def lifespan(app: FastAPI):
    db_url = os.environ.get("DATABASE_URL")
    if db_url and getattr(app.state, "checkpointer", None) is None:
        pool = AsyncConnectionPool(
            conninfo=db_url,
            max_size=10,
            kwargs={"autocommit": True, "prepare_threshold": 0},
            open=False,
        )
        await pool.open()
        checkpointer = AsyncPostgresSaver(pool)
        await checkpointer.setup()
        app.state.pool = pool
        app.state.checkpointer = checkpointer
        try:
            yield
        finally:
            await pool.close()
    else:
        yield


app = FastAPI(title="vin-day28-agent-api", version="1.0.0", lifespan=lifespan)


def _get_auth(authorization: str | None = Header(default=None)) -> tuple[Claims, str]:
    try:
        raw = bearer_token(authorization)
        claims = verify_token(raw)
        return claims, raw
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=exc.code) from exc


def _user_passwords() -> dict[str, tuple[str, str]]:
    users: dict[str, tuple[str, str]] = {}
    if os.environ.get("ANALYST_PASSWORD"):
        users["analyst"] = (os.environ["ANALYST_PASSWORD"], "analyst")
    if os.environ.get("VIEWER_PASSWORD"):
        users["viewer"] = (os.environ["VIEWER_PASSWORD"], "viewer")
    if os.environ.get("ADMIN_PASSWORD"):
        users["admin"] = (os.environ["ADMIN_PASSWORD"], "admin")
    return users


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
def login(body: LoginRequest) -> dict[str, str]:
    entry = _user_passwords().get(body.username)
    if not entry:
        raise HTTPException(status_code=401, detail="invalid credentials")
    expected_pw, role = entry
    if not hmac.compare_digest(body.password.encode("utf-8"), expected_pw.encode("utf-8")):
        raise HTTPException(status_code=401, detail="invalid credentials")
    token = issue_token(subject=body.username, role=role, ttl_seconds=3600)
    return {"access_token": token, "token_type": "bearer", "role": role}


@app.get("/sandbox/probe")
async def sandbox_probe(_auth: tuple[Claims, str] = Depends(_get_auth)) -> dict[str, str]:
    try:
        return await call_sandbox_probe()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"sandbox unavailable: {type(exc).__name__}") from exc


@app.post("/tools/call")
async def tools_call(
    body: ToolCallRequest,
    auth: tuple[Claims, str] = Depends(_get_auth),
) -> dict[str, Any]:
    claims, raw_jwt = auth
    tool = body.tool
    if tool not in ALL_TOOL_ROLES:
        raise HTTPException(status_code=404, detail=f"unknown tool: {tool}")
    if claims.role not in ALL_TOOL_ROLES[tool]:
        AGENT_TOOL_DENIED.labels(tool=tool, role=claims.role).inc()
        raise HTTPException(status_code=403, detail=f"role {claims.role} is not allowed to call {tool}")
    if tool == "create_credit_request":
        AGENT_TOOL_DENIED.labels(tool=tool, role=claims.role).inc()
        raise HTTPException(
            status_code=403,
            detail="create_credit_request requires human approval via /chat and /chat/resume",
        )

    AGENT_TOOL_CALLS.labels(tool=tool).inc()
    try:
        if tool in MCP_TOOL_SERVER:
            result = await call_mcp_tool(tool, body.args, raw_jwt)
        elif tool == "run_python":
            code = body.args.get("code")
            if not isinstance(code, str) or not code.strip():
                raise HTTPException(status_code=422, detail="code is required")
            result = await call_sandbox_run(code)
        elif tool == "ask_research_agent":
            question = body.args.get("question")
            if not isinstance(question, str) or not question.strip():
                raise HTTPException(status_code=422, detail="question is required")
            result = await call_research_agent(question)
        else:
            raise HTTPException(status_code=404, detail=f"unknown tool: {tool}")
    except HTTPException:
        raise
    except PermissionError as exc:
        AGENT_TOOL_DENIED.labels(tool=tool, role=claims.role).inc()
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"tool error: {exc}") from exc

    return {"tool": tool, "result": result}


@app.get("/threads/{thread_id}")
async def get_thread(
    thread_id: str,
    auth: tuple[Claims, str] = Depends(_get_auth),
) -> dict[str, Any]:
    claims, _ = auth
    checkpointer = getattr(app.state, "checkpointer", None)
    if checkpointer is None:
        raise HTTPException(status_code=503, detail="checkpointer unavailable")

    thread_key = f"{claims.sub}:{thread_id}"
    tup = await checkpointer.aget_tuple({"configurable": {"thread_id": thread_key}})
    if tup is None:
        raise HTTPException(status_code=404, detail="thread not found")

    channel_values = (tup.checkpoint or {}).get("channel_values") or {}
    msgs = channel_values.get("messages") or []
    if not msgs:
        raise HTTPException(status_code=404, detail="thread not found")

    checkpoint_id = (tup.config.get("configurable") or {}).get("checkpoint_id") or (tup.checkpoint or {}).get("id")
    last = [
        {"role": getattr(m, "type", "unknown"), "content": _extract_text(getattr(m, "content", ""))[:500]}
        for m in msgs[-4:]
    ]
    return {
        "thread_id": thread_id,
        "messages": len(msgs),
        "checkpoint_id": checkpoint_id,
        "last": last,
    }


@app.post("/chat")
async def chat(
    body: ChatRequest,
    auth: tuple[Claims, str] = Depends(_get_auth),
) -> dict[str, Any]:
    claims, raw_jwt = auth
    thread_id = (body.thread_id or "").strip() or uuid.uuid4().hex[:16]
    thread_key = f"{claims.sub}:{thread_id}"
    trace_id = uuid.uuid4().hex
    started = time.monotonic()

    try:
        response, recorder = await run_agent_turn(
            checkpointer=app.state.checkpointer,
            claims=claims,
            user_jwt=raw_jwt,
            thread_id=thread_id,
            message=body.message,
            resume_payload=None,
            trace_id=trace_id,
            on_tool_call=lambda t: AGENT_TOOL_CALLS.labels(tool=t).inc(),
            on_tool_denied=lambda t, r: AGENT_TOOL_DENIED.labels(tool=t, role=r).inc(),
            llm_override=getattr(app.state, "llm_override", None),
        )
        AGENT_CHATS_TOTAL.labels(outcome=response["status"]).inc()
        AGENT_CHAT_SECONDS.observe(time.monotonic() - started)
        await emit_langfuse_trace(
            trace_id=trace_id,
            session_id=thread_key,
            user_id=claims.sub,
            input_payload={"message": body.message, "thread_id": thread_id, "role": claims.role},
            output_payload=response,
            spans=recorder.spans,
        )
        return response
    except Exception as exc:
        AGENT_CHATS_TOTAL.labels(outcome="error").inc()
        AGENT_CHAT_SECONDS.observe(time.monotonic() - started)
        raise HTTPException(status_code=500, detail=f"agent chat failed: {type(exc).__name__}") from exc


@app.post("/chat/resume")
async def chat_resume(
    body: ResumeRequest,
    auth: tuple[Claims, str] = Depends(_get_auth),
) -> dict[str, Any]:
    claims, raw_jwt = auth
    if claims.role not in ("analyst", "admin"):
        AGENT_TOOL_DENIED.labels(tool="create_credit_request", role=claims.role).inc()
        raise HTTPException(status_code=403, detail="Only analyst or admin can approve credit requests")

    thread_id = body.thread_id.strip()
    thread_key = f"{claims.sub}:{thread_id}"
    exists, pending = await has_pending_interrupt(app.state.checkpointer, thread_key)
    if not exists:
        raise HTTPException(status_code=404, detail="thread not found")
    if not pending:
        raise HTTPException(status_code=409, detail="no pending approval for this thread")

    trace_id = uuid.uuid4().hex
    started = time.monotonic()
    try:
        response, recorder = await run_agent_turn(
            checkpointer=app.state.checkpointer,
            claims=claims,
            user_jwt=raw_jwt,
            thread_id=thread_id,
            message=None,
            resume_payload={"approved": bool(body.approve), "by": claims.sub},
            trace_id=trace_id,
            on_tool_call=lambda t: AGENT_TOOL_CALLS.labels(tool=t).inc(),
            on_tool_denied=lambda t, r: AGENT_TOOL_DENIED.labels(tool=t, role=r).inc(),
            llm_override=getattr(app.state, "llm_override", None),
        )
        AGENT_CHATS_TOTAL.labels(outcome=response["status"]).inc()
        AGENT_CHAT_SECONDS.observe(time.monotonic() - started)
        await emit_langfuse_trace(
            trace_id=trace_id,
            session_id=thread_key,
            user_id=claims.sub,
            input_payload={"resume": True, "approve": body.approve, "thread_id": thread_id, "role": claims.role},
            output_payload=response,
            spans=recorder.spans,
        )
        return response
    except Exception as exc:
        AGENT_CHATS_TOTAL.labels(outcome="error").inc()
        AGENT_CHAT_SECONDS.observe(time.monotonic() - started)
        raise HTTPException(status_code=500, detail=f"agent resume failed: {type(exc).__name__}") from exc

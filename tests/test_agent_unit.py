"""Offline unit & regression tests for Member D (agent-api, sandbox-runner, proxy, HITL)."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load_module(name: str, rel_path: str):
    if name in sys.modules:
        return sys.modules[name]
    path = ROOT / rel_path
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_sandbox_hardening_kwargs():
    pytest.importorskip("docker")
    sb = _load_module("sandbox_app_test", "agent/sandbox-runner/app.py")
    kwargs = sb._build_container_kwargs("print(1+1)", runtime=None)
    assert kwargs["image"] == sb.SANDBOX_IMAGE
    assert kwargs["command"] == ["python", "-I", "-c", "print(1+1)"]
    assert kwargs["network_mode"] == "none"
    assert kwargs["read_only"] is True
    assert kwargs["cap_drop"] == ["ALL"]
    assert "no-new-privileges:true" in kwargs["security_opt"]
    assert kwargs["user"] == "65534:65534"
    assert kwargs["pids_limit"] > 0
    assert kwargs["mem_limit"] == kwargs["memswap_limit"]
    assert "noexec" in kwargs["tmpfs"]["/tmp"]
    assert kwargs["log_config"]["config"]["max-size"] == "1m"
    assert "runtime" not in kwargs

    kwargs_gvisor = sb._build_container_kwargs("print(1)", runtime="runsc")
    assert kwargs_gvisor["runtime"] == "runsc"


def test_sandbox_bounded_log_reader():
    pytest.importorskip("docker")
    sb = _load_module("sandbox_app_test", "agent/sandbox-runner/app.py")
    chunks_yielded = 0

    def _huge_stream():
        nonlocal chunks_yielded
        for _ in range(10_000):
            chunks_yielded += 1
            yield b"A" * 1024

    fake_container = MagicMock()
    fake_container.logs.return_value = _huge_stream()
    out = sb._read_bounded_logs(fake_container, stdout=True, stderr=False, max_chars=100)
    assert len(out) == 100
    assert chunks_yielded <= 2, f"Expected stream to stop early, yielded {chunks_yielded} chunks"


def test_sandbox_detect_runtime():
    pytest.importorskip("docker")
    sb = _load_module("sandbox_app_test", "agent/sandbox-runner/app.py")
    client_gvisor = MagicMock()
    client_gvisor.info.return_value = {"Runtimes": {"runsc": {}, "runc": {}}, "DefaultRuntime": "runc"}
    assert sb._detect_runtime(client_gvisor) == ("runsc", "runsc")

    client_runc = MagicMock()
    client_runc.info.return_value = {"Runtimes": {"runc": {}}, "DefaultRuntime": "runc"}
    assert sb._detect_runtime(client_runc) == (None, "runc")


def test_agent_idempotency_and_validation():
    pytest.importorskip("langgraph")
    sys.path.insert(0, str(ROOT / "agent" / "agent-api"))
    sys.path.insert(0, str(ROOT))
    ag = _load_module("agent_graph_test", "agent/agent-api/agent_graph.py")

    k1 = ag.compute_idempotency_key("analyst:t1", "C-1001", 50_000_000, "Mở rộng")
    k2 = ag.compute_idempotency_key("analyst:t1", " C-1001 ", 50_000_000, " Mở rộng ")
    k3 = ag.compute_idempotency_key("analyst:t2", "C-1001", 50_000_000, "Mở rộng")
    assert k1 == k2
    assert k1 != k3
    assert 8 <= len(k1) <= 80

    assert ag.validate_credit_request_args("C-1001", 100_000_000, "Lý do") is None
    assert ag.validate_credit_request_args("N/A", 100_000_000, "Lý do") is not None
    assert ag.validate_credit_request_args("C-1001", 0, "Lý do") is not None
    assert ag.validate_credit_request_args("C-1001", 6_000_000_000, "Lý do") is not None
    assert ag.validate_credit_request_args("C-1001", 100_000_000, "   ") is not None


def test_agent_tool_role_matrix_complete():
    sys.path.insert(0, str(ROOT / "agent" / "agent-api"))
    cl = _load_module("agent_clients_test", "agent/agent-api/clients.py")
    assert len(cl.ALL_TOOL_ROLES) == 10
    assert "viewer" not in cl.ALL_TOOL_ROLES["read_erp"]
    assert "viewer" not in cl.ALL_TOOL_ROLES["create_credit_request"]
    assert "viewer" not in cl.ALL_TOOL_ROLES["ask_research_agent"]
    assert "viewer" in cl.ALL_TOOL_ROLES["read_crm"]
    assert "viewer" in cl.ALL_TOOL_ROLES["run_python"]
    assert "analyst" in cl.ALL_TOOL_ROLES["create_credit_request"]
    assert "analyst" in cl.ALL_TOOL_ROLES["ask_research_agent"]


def test_mcp_proxy_never_silently_falls_back():
    pytest.importorskip("mcp")
    sys.path.insert(0, str(ROOT / "agent" / "agent-api"))
    cl = _load_module("agent_clients_test", "agent/agent-api/clients.py")

    direct_mock = AsyncMock(return_value={"should": "not_be_called"})
    proxy_mock = AsyncMock(side_effect=RuntimeError("MCP proxy transport error: ConnectError"))
    with patch.dict(os.environ, {"MCP_URL": "http://litellm:4000/mcp", "LITELLM_API_KEY": "sk-test"}):
        with patch.object(cl, "_call_mcp_via_proxy", proxy_mock), patch.object(cl, "_call_mcp_direct", direct_mock):
            with pytest.raises(RuntimeError, match="MCP proxy transport error"):
                asyncio.run(cl.call_mcp_tool("read_crm", {"limit": 1}, "jwt"))
    assert direct_mock.await_count == 0


def test_tools_call_blocks_hitl_bypass_for_analyst_and_viewer():
    pytest.importorskip("fastapi")
    pytest.importorskip("langgraph")
    from fastapi.testclient import TestClient

    sys.path.insert(0, str(ROOT / "agent" / "agent-api"))
    sys.path.insert(0, str(ROOT))
    from shared.auth import issue_token

    app_mod = _load_module("agent_app_test", "agent/agent-api/app.py")
    mcp_mock = AsyncMock(return_value={"request_id": "R-999"})
    with patch.dict(os.environ, {"JWT_SECRET": "test-jwt-secret-1234567890"}):
        analyst_tok = issue_token("analyst", "analyst", 300)
        viewer_tok = issue_token("viewer", "viewer", 300)
        with patch.object(app_mod, "call_mcp_tool", mcp_mock):
            client = TestClient(app_mod.app)
            for tok in (analyst_tok, viewer_tok):
                resp = client.post(
                    "/tools/call",
                    headers={"Authorization": f"Bearer {tok}"},
                    json={
                        "tool": "create_credit_request",
                        "args": {"account_id": "C-1001", "requested_vnd": 50_000_000, "reason": "bypass", "idempotency_key": "bypass-key-01"},
                    },
                )
                assert resp.status_code == 403
    assert mcp_mock.await_count == 0


def test_chat_resume_rejects_missing_or_non_interrupted_thread():
    pytest.importorskip("fastapi")
    pytest.importorskip("langgraph")
    from fastapi.testclient import TestClient

    sys.path.insert(0, str(ROOT / "agent" / "agent-api"))
    sys.path.insert(0, str(ROOT))
    from shared.auth import issue_token

    app_mod = _load_module("agent_app_test", "agent/agent-api/app.py")
    fake_cp = MagicMock()
    app_mod.app.state.checkpointer = fake_cp

    with patch.dict(os.environ, {"JWT_SECRET": "test-jwt-secret-1234567890"}):
        analyst_tok = issue_token("analyst", "analyst", 300)
        viewer_tok = issue_token("viewer", "viewer", 300)
        client = TestClient(app_mod.app)

        # Viewer gets 403 regardless of thread state
        r_viewer = client.post(
            "/chat/resume",
            headers={"Authorization": f"Bearer {viewer_tok}"},
            json={"thread_id": "t1", "approve": True},
        )
        assert r_viewer.status_code == 403

        # Missing thread -> 404
        with patch.object(app_mod, "has_pending_interrupt", AsyncMock(return_value=(False, False))):
            r_missing = client.post(
                "/chat/resume",
                headers={"Authorization": f"Bearer {analyst_tok}"},
                json={"thread_id": "no-such-thread", "approve": True},
            )
            assert r_missing.status_code == 404

        # Existing thread without pending interrupt (normal or already resumed) -> 409
        with patch.object(app_mod, "has_pending_interrupt", AsyncMock(return_value=(True, False))):
            r_conflict = client.post(
                "/chat/resume",
                headers={"Authorization": f"Bearer {analyst_tok}"},
                json={"thread_id": "already-done", "approve": True},
            )
            assert r_conflict.status_code == 409


def test_retry_after_empty_answer_respects_interrupt():
    pytest.importorskip("langgraph")
    sys.path.insert(0, str(ROOT / "agent" / "agent-api"))
    sys.path.insert(0, str(ROOT))
    from shared.auth import Claims

    ag = _load_module("agent_graph_test", "agent/agent-api/agent_graph.py")
    fake_agent = MagicMock()
    # First invoke returns empty AI text; retry invoke triggers a pending HITL interrupt.
    fake_agent.ainvoke = AsyncMock(
        side_effect=[
            {"messages": [MagicMock(type="ai", content="")]},
            {"messages": [], "__interrupt__": [MagicMock(value={"action": "create_credit_request", "account_id": "C-1001", "requested_vnd": 1000, "reason": "x", "message": "confirm?"})]},
        ]
    )
    fake_agent.aget_state = AsyncMock(return_value=MagicMock(tasks=()))
    with patch.object(ag, "create_react_agent", return_value=fake_agent):
        resp, _ = asyncio.run(
            ag.run_agent_turn(
                checkpointer=MagicMock(),
                claims=Claims("analyst", "analyst", 0, 9999999999),
                user_jwt="jwt",
                thread_id="t-retry",
                message="test",
                resume_payload=None,
                trace_id="0" * 32,
                on_tool_call=lambda _: None,
                on_tool_denied=lambda _t, _r: None,
                llm_override=MagicMock(),
            )
        )
    assert resp["status"] == "approval_required"
    assert resp["interrupt"]["action"] == "create_credit_request"


def test_research_agent_accepts_doc_id_payload():
    text = (ROOT / "research_agent" / "app.py").read_text(encoding="utf-8")
    assert 'doc.get("doc_id")' in text

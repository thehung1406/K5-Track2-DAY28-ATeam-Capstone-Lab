"""Offline unit tests for Member D (agent-api, sandbox-runner, research-agent doc_id fix)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock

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
    assert "runtime" not in kwargs

    kwargs_gvisor = sb._build_container_kwargs("print(1)", runtime="runsc")
    assert kwargs_gvisor["runtime"] == "runsc"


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


def test_research_agent_accepts_doc_id_payload():
    text = (ROOT / "research_agent" / "app.py").read_text(encoding="utf-8")
    assert 'doc.get("doc_id")' in text

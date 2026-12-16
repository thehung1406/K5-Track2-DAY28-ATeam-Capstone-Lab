from pathlib import Path

def test_litellm_registers_three_streamable_servers():
    text = Path("gateway/litellm.yaml").read_text(encoding="utf-8")
    for name in ("mcp_data", "mcp_knowledge", "mcp_actions"):
        assert name in text
        assert "transport: http" in text

def test_provisioner_never_prints_key_values():
    text = Path("gateway/provision_keys.py").read_text(encoding="utf-8")
    assert "GATEWAY_KEY_FILE" in text
    assert "json.dumps(provision()" in text
    assert "key" not in text.split("print(json.dumps(provision()", 1)[-1]

def test_a2a_metrics_and_dependency_outcomes_exist():
    text = Path("research_agent/app.py").read_text(encoding="utf-8")
    assert "day28_a2a_tasks_total" in text
    assert 'outcome="completed"' in text
    assert 'outcome="failed"' in text

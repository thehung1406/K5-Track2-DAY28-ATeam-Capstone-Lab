from gateway.provision_keys import SERVICES

def test_all_three_service_identities_are_provisioned():
    assert set(SERVICES) == {"agent-api", "research-agent", "mcp-knowledge"}
    assert SERVICES["mcp-knowledge"][0] == "KNOWLEDGE_VIRTUAL_KEY"

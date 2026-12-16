import sqlite3
import pytest

from gateway.idempotency import CreditRequestStore
from gateway.qdrant import VECTOR_SIZE, point_id, search_request
from shared.rbac import allowed_document_roles, qdrant_filter, require_tool


def test_role_filter_is_server_side():
    assert qdrant_filter("viewer")["must"][0]["match"]["any"] == ["viewer"]
    assert set(qdrant_filter("analyst")["must"][0]["match"]["any"]) == {"viewer", "analyst"}

def test_restricted_tools_are_denied():
    with pytest.raises(PermissionError):
        require_tool("viewer", "read_erp")
    with pytest.raises(PermissionError):
        require_tool("viewer", "create_credit_request")
    require_tool("analyst", "create_credit_request")

@pytest.mark.parametrize(("role", "tool", "allowed"), [
    ("viewer", "describe_dataset", True), ("research", "describe_dataset", True),
    ("research", "search_documents", True), ("research", "read_erp", False),
    ("viewer", "read_erp", False), ("analyst", "read_erp", True),
    ("admin", "create_credit_request", True), ("research", "create_credit_request", False),
])
def test_complete_tool_role_matrix(role, tool, allowed):
    if allowed:
        require_tool(role, tool)
    else:
        with pytest.raises(PermissionError):
            require_tool(role, tool)

def test_qdrant_request_validates_dimension_and_category():
    request = search_request("research", [0.0] * VECTOR_SIZE, category="credit")
    assert request["filter"]["must"][-1]["match"]["value"] == "credit"
    with pytest.raises(ValueError):
        search_request("viewer", [0.0])

def test_point_id_is_stable():
    assert point_id("DOC-1") == point_id("DOC-1")
    assert point_id("DOC-1") != point_id("DOC-2")

def test_credit_request_is_idempotent():
    store = CreditRequestStore(sqlite3.connect(":memory:"))
    first = store.create("C-1", 1000, "test", "intent-1234")
    replay = store.create("C-1", 1000, "test", "intent-1234")
    assert first.created and not first.idempotent_replay
    assert replay.idempotent_replay and replay.request_id == first.request_id
    assert store.db.execute("SELECT count(*) FROM credit_requests").fetchone()[0] == 1

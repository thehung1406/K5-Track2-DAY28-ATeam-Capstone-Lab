from gateway.postgres import create_credit_request


def test_postgres_sql_is_parameterized_and_uses_unique_key():
    source = open("gateway/postgres.py", encoding="utf-8").read()
    assert "idempotency_key = %s" in source
    assert "INSERT INTO erp.credit_requests" in source
    assert "FOR UPDATE" in source


def test_conflicting_replay_is_explicit():
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def execute(self, *args): pass
        def fetchone(self): return ("R-1", "submitted", "C-1", 100, "old")
    class Conn:
        def cursor(self): return Cursor()
        def commit(self): pass
    try:
        create_credit_request(Conn(), "C-1", 200, "new", "intent-1234")
    except ValueError as exc:
        assert "conflicts" in str(exc)
    else:
        raise AssertionError("conflicting replay was accepted")

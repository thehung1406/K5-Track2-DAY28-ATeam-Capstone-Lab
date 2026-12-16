import pytest

from gateway.pipeline_contract import account_facts, region_summary, validate_gold_request


def test_account_facts_requires_account_id_before_transport():
    with pytest.raises(ValueError):
        validate_gold_request("account_facts", None)
    with pytest.raises(ValueError):
        validate_gold_request("account_facts", "C-bad")
    validate_gold_request("account_facts", "C-100")


def test_gold_results_preserve_authoritative_version():
    assert account_facts({"account_id": "C-100", "gold_version": 7})[0]["gold_version"] == 7
    assert region_summary({"gold_version": "v7", "rows": [{"region": "north"}]}) == [{"region": "north", "gold_version": "v7"}]
    with pytest.raises(ValueError):
        region_summary({"rows": []})

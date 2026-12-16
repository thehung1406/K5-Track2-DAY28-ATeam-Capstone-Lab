import re

ACCOUNT_ID = re.compile(r"C-[0-9]+\Z")

def validate_gold_request(view: str, account_id: str | None) -> None:
    if view not in {"account_facts", "region_summary"}:
        raise ValueError("invalid view")
    if view == "account_facts" and (not account_id or not ACCOUNT_ID.fullmatch(account_id)):
        raise ValueError("account_id is required for account_facts")
    if account_id and not ACCOUNT_ID.fullmatch(account_id):
        raise ValueError("invalid account_id")

def account_facts(payload: object) -> list[dict]:
    if not isinstance(payload, dict) or "gold_version" not in payload:
        raise ValueError("Pipeline account facts missing gold_version")
    return [payload]

def region_summary(payload: object) -> list[dict]:
    if not isinstance(payload, dict) or not isinstance(payload.get("gold_version"), (int, str)):
        raise ValueError("Pipeline region summary missing gold_version")
    rows = payload.get("rows")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("Pipeline region summary rows are malformed")
    return [dict(row, gold_version=payload["gold_version"]) for row in rows]

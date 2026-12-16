"""Idempotently provision LiteLLM service keys without printing secrets.

Usage: python -m gateway.provision_keys
The returned key material is stored only in .work/gateway-keys.json, which is
gitignored. Existing local keys are reused and verified via /key/info.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import httpx

SERVICES = {
    "agent-api": ("AGENT_VIRTUAL_KEY", 1.0),
    "research-agent": ("RESEARCH_VIRTUAL_KEY", 0.5),
    "mcp-knowledge": ("KNOWLEDGE_VIRTUAL_KEY", float(os.getenv("KNOWLEDGE_KEY_BUDGET", "1.0"))),
}

def _client() -> httpx.Client:
    base = os.getenv("LITELLM_BASE_URL", "http://localhost:28108").rstrip("/")
    master = os.environ["LITELLM_MASTER_KEY"]
    return httpx.Client(base_url=base, headers={"Authorization": f"Bearer {master}", "Content-Type": "application/json"}, timeout=30)

def _info(client: httpx.Client, key: str) -> dict:
    response = client.get("/key/info", headers={"Authorization": f"Bearer {key}"})
    response.raise_for_status()
    return response.json().get("info", response.json())

def provision() -> dict[str, dict]:
    path = Path(os.getenv("GATEWAY_KEY_FILE", ".work/gateway-keys.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    saved = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    result: dict[str, dict] = {}
    with _client() as client:
        for alias, (env_name, budget) in SERVICES.items():
            key = saved.get(alias, {}).get("key") or os.getenv(env_name)
            info = None
            if key:
                try: info = _info(client, key)
                except httpx.HTTPStatusError: key = None
            if not key:
                response = client.post("/key/generate", json={"key_alias": alias, "max_budget": budget, "budget_duration": "30d"})
                response.raise_for_status()
                payload = response.json()
                key = payload["key"]
                info = _info(client, key)
            actual = info.get("max_budget")
            if actual is not None and float(actual) != budget:
                raise RuntimeError(f"budget mismatch for {alias}")
            result[alias] = {"key": key, "token_id": info.get("token_id"), "max_budget": actual or budget}
    path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    try: path.chmod(0o600)
    except OSError: pass
    return {name: {k: v for k, v in value.items() if k != "key"} for name, value in result.items()}

if __name__ == "__main__":
    print(json.dumps(provision(), indent=2))

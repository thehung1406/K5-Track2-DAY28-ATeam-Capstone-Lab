# Member C — Gateway/Tools integration contract

This document is the handoff contract for the agent branch. The services independently verify the caller JWT; the gateway must forward the original user bearer token to each MCP request.

## Components

| Component | Path / port | Contract |
|---|---|---|
| Shared JWT/RBAC | `shared/auth.py`, `shared/rbac.py` | HS256, issuer `vin-day28`, required `sub`, `role`, `iat`, `exp` |
| Data MCP | `gateway/mcp-data/server.py`, 28112 | five read-only FastMCP tools |
| Knowledge MCP | `gateway/mcp-knowledge/server.py`, 28113 | role-filtered search and lookup |
| Actions MCP | `gateway/mcp-actions/server.py`, 28114 | analyst/admin only; idempotent writes; production SQL adapter in `gateway/postgres.py` |
| Research A2A | `research_agent.app:app`, 28111 | public card; bearer-protected task endpoint |

The three entrypoints use the pinned MCP SDK `FastMCP(..., stateless_http=True, json_response=True)` with `streamable_http_app()` served by Uvicorn on `0.0.0.0:8000`. Tool authorization reads the request-scoped `Authorization` header from MCP `Context`, not a tool argument.

## RBAC

`viewer` can read CRM, Gold, lineage and viewer documents. `analyst` additionally reads ERP and creates credit requests. `admin` has all three document levels. `research` can describe datasets and retrieve documents, but has no CRM/ERP/Gold/write access. Filtering is constructed in the Qdrant request (`min_role`) before retrieval; `get_document` must use the same policy.

## Idempotency

`CreditRequestStore` is an isolated SQLite test double. Production wiring uses `gateway/postgres.py`: it validates inputs, locks an existing key, rejects conflicting replay payloads, checks the account, and inserts through a transaction. The Platform/Data schema supplies the actual `UNIQUE(idempotency_key)` constraint.

## Agent integration

Use the short tool names in `gateway.contracts.TOOLS`. For every proxied request, preserve `Authorization: Bearer <user JWT>`; do not replace it with the LiteLLM virtual key. The virtual key authenticates the gateway to LiteLLM, while the user JWT authenticates the tool call. Agent-side HITL must happen before calling `create_credit_request`, and the stable idempotency key must be derived from the user intent.

Gold and lineage reads are delegated to Pipeline (`/facts/{account_id}`, `/gold/region_summary`, `/lineage/events?limit=`) with `PIPELINE_TOKEN`; they are not read directly from serving tables. `account_facts` requires a validated `C-<digits>` account ID, and every Gold response must carry the authoritative `gold_version` (region rows receive the envelope version).

## Run and test

```powershell
python -m pytest tests/member_c -q
python -m compileall shared gateway research_agent
```

Provision service keys with `python -m gateway.provision_keys`; the utility stores secret values only in `.work/gateway-keys.json`, reuses valid keys, and prints only aliases/budgets. It provisions `agent-api`, `research-agent` and `mcp-knowledge`; `KNOWLEDGE_KEY_BUDGET` defaults to 1.0 USD as a configurable local default, not an official assignment budget. Copy generated values into ignored Compose environment variables (`AGENT_VIRTUAL_KEY`, `RESEARCH_VIRTUAL_KEY`, `KNOWLEDGE_VIRTUAL_KEY`); the JSON file is not auto-injected into Compose. LiteLLM proxy clients must send `x-mcp-mcp_data-authorization`, `x-mcp-mcp_knowledge-authorization`, or `x-mcp-mcp_actions-authorization` containing the user bearer token. The downstream MCP servers independently verify that JWT.

Disposable live verification completed on 2026-12-16: Qdrant rejected missing/invalid keys (401/401) and accepted the valid key (200); PostgreSQL replay returned the same request ID with one row and rejected a conflicting payload; MCP SDK `initialize`/`tools/list` returned five Data tools, an analyst CRM call succeeded, and viewer ERP was denied. Research now uses the MCP SDK streamable HTTP client and rejects malformed/error/empty retrieval results before any LLM call. Full proxy, embedding, and provider checks still require the Platform/Data/LiteLLM stack.

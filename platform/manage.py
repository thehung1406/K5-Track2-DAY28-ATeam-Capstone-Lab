"""Local entry points shared by PowerShell and GNU Make."""
import base64
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True)


def _read_env() -> dict[str, str]:
    path = Path(".env")
    if not path.exists():
        return {}
    return dict(
        line.split("=", 1)
        for line in path.read_text(encoding="utf-8-sig").splitlines()
        if line and not line.startswith("#") and "=" in line
    )


def init():
    path = Path(".env")
    values = {}
    lines = path.read_text(encoding="utf-8-sig").splitlines() if path.exists() else []
    positions = {}
    for index, line in enumerate(lines):
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            positions[key] = index
            values[key] = value
    changed = False
    for line in Path(".env.example").read_text(encoding="utf-8-sig").splitlines():
        if line.startswith("#") or not line.endswith("="):
            continue
        key = line[:-1]
        if key in ("LLM_MODEL", "LLM_API_KEY"):
            continue
        if not values.get(key):
            prefix = (
                "sk-" if "VIRTUAL_KEY" in key or key == "LITELLM_MASTER_KEY"
                else "pk-lf-" if key == "LANGFUSE_PUBLIC_KEY"
                else "sk-lf-" if key == "LANGFUSE_SECRET_KEY"
                else ""
            )
            values[key] = prefix + secrets.token_hex(32)
            entry = f"{key}={values[key]}"
            if key in positions:
                lines[positions[key]] = entry
            else:
                lines.append(entry)
            changed = True
    if changed:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=ROOT, suffix=".env", delete=False
        ) as stream:
            stream.write("\n".join(lines) + "\n")
        os.replace(stream.name, path)
    if os.name != "nt" and path.exists():
        path.chmod(0o600)
    directory = Path(".work/scrape")
    directory.mkdir(parents=True, exist_ok=True)
    directory.parent.chmod(0o700)
    directory.chmod(0o755)  # Bind-mounted into Prometheus, which runs as nobody.
    for job, key in {
        "pipeline": "PIPELINE_TOKEN",
        "qdrant": "QDRANT_API_KEY",
        "sandbox-runner": "SANDBOX_TOKEN",
        "litellm": "LITELLM_MASTER_KEY",
    }.items():
        token_file = directory / job
        token_file.write_text(values[key], encoding="utf-8")
        token_file.chmod(0o644)
    return values


def models():
    revision = "e8f8c211226b894fcb81acc59f3b34ba3efd5f42"
    marker = Path("models/embed/.day28-revision")
    if (
        marker.exists()
        and marker.read_text(encoding="utf-8").strip() == revision
        and Path("models/embed/model.safetensors").is_file()
    ):
        return
    from huggingface_hub import snapshot_download

    snapshot_download(
        "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
        revision=revision,
        local_dir="models/embed",
        allow_patterns=["*.json", "*.txt", "*.model", "model.safetensors"],
    )
    marker.write_text(revision, encoding="utf-8")


def storage():
    init()
    compose("up", "-d", "--wait", "postgres", "minio")
    compose(
        "exec",
        "-T",
        "minio",
        "sh",
        "-ec",
        'mcli alias set platform http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && '
        "mcli mb --ignore-existing platform/lake platform/artifacts platform/langfuse",
    )


def core():
    storage()
    models()
    compose("up", "-d", "--wait", "vllm-embedding", "qdrant")


def obs():
    core()
    compose(
        "up",
        "-d",
        "--wait",
        "clickhouse",
        "redis",
        "langfuse-web",
        "langfuse-worker",
        "prometheus",
        "grafana",
    )


def _ensure_litellm_virtual_keys(values: dict[str, str]) -> None:
    master_key = values.get("LITELLM_MASTER_KEY", "")
    if not master_key:
        return
    agent_budget = float(os.getenv("AGENT_KEY_BUDGET", "2.5"))
    key_specs = [
        ("AGENT_VIRTUAL_KEY", "agent-api", agent_budget),
        ("RESEARCH_VIRTUAL_KEY", "research-agent", 0.5),
        ("PIPELINE_VIRTUAL_KEY", "pipeline", 1.0),
        ("KNOWLEDGE_VIRTUAL_KEY", "mcp-knowledge", 1.0),
    ]
    headers = {
        "Authorization": f"Bearer {master_key}",
        "Content-Type": "application/json",
    }
    mcp_server_ids: list[str] = []
    try:
        srv_req = urllib.request.Request("http://127.0.0.1:28108/v1/mcp/server", headers=headers)
        with urllib.request.urlopen(srv_req, timeout=10) as resp:
            servers = json.load(resp)
            mcp_server_ids = [s["server_id"] for s in servers if isinstance(s, dict) and s.get("server_id")]
    except Exception:
        mcp_server_ids = []

    for env_key, alias, budget in key_specs:
        vkey = values.get(env_key, "")
        if not vkey:
            continue
        # Query in the request body so the virtual key stays out of access logs.
        info_req = urllib.request.Request(
            "http://127.0.0.1:28108/v2/key/info",
            data=json.dumps({"keys": [vkey]}).encode(), headers=headers,
        )
        exists = False
        with urllib.request.urlopen(info_req, timeout=10) as resp:
            if json.load(resp)["info"]:
                exists = True
        if not exists:
            body: dict = {"key": vkey, "key_alias": alias, "max_budget": budget}
            if alias == "agent-api" and mcp_server_ids:
                body["object_permission"] = {"mcp_servers": mcp_server_ids}
            gen_req = urllib.request.Request(
                "http://127.0.0.1:28108/key/generate",
                data=json.dumps(body).encode("utf-8"),
                headers=headers,
                method="POST",
            )
            with urllib.request.urlopen(gen_req, timeout=15) as resp:
                if resp.status not in (200, 201):
                    raise RuntimeError(f"Không thể khởi tạo virtual key {alias}: HTTP {resp.status}")
        elif alias == "agent-api":
            upd_body: dict = {"key": vkey, "max_budget": budget}
            if mcp_server_ids:
                upd_body["object_permission"] = {"mcp_servers": mcp_server_ids}
            upd_req = urllib.request.Request(
                "http://127.0.0.1:28108/key/update",
                data=json.dumps(upd_body).encode("utf-8"),
                headers=headers,
                method="POST",
            )
            with urllib.request.urlopen(upd_req, timeout=15) as resp:
                if resp.status not in (200, 201):
                    raise RuntimeError(f"Không thể cập nhật quyền/ngân sách cho key {alias}: HTTP {resp.status}")


def init_airflow(values):
    compose("run", "--rm", "-T", "--no-deps", "airflow", "db", "migrate")
    # Only the bootstrap container receives the web administrator's credential.
    subprocess.run(
        ["docker", "compose", "run", "--rm", "-T", "--no-deps",
         "-e", "AIRFLOW_ADMIN_PASSWORD", "--entrypoint", "python", "airflow", "-"],
        input=(ROOT / "platform/airflow_admin.py").read_bytes(),
        env={**os.environ, "AIRFLOW_ADMIN_PASSWORD": values["AIRFLOW_ADMIN_PASSWORD"]},
        check=True,
    )


def _bootstrap_lakehouse(values: dict[str, str]) -> None:
    """Ensure Gold publication and Qdrant docs index exist immediately after `make up`."""
    token = values.get("PIPELINE_TOKEN", "")
    qdrant_key = values.get("QDRANT_API_KEY", "")
    if not token:
        return
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def _run_step(step: str) -> dict:
        req = urllib.request.Request(
            f"http://127.0.0.1:28116/steps/{step}",
            data=json.dumps({"airflow_run_id": "bootstrap-up"}).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.load(resp)

    need_gold = False
    try:
        pub_req = urllib.request.Request("http://127.0.0.1:28116/publication", headers=headers)
        with urllib.request.urlopen(pub_req, timeout=10) as resp:
            if resp.status != 200:
                need_gold = True
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            need_gold = True
        else:
            raise

    if need_gold:
        for _ in range(15):
            if _run_step("bronze").get("changed"):
                break
            time.sleep(3)
        for step in ("silver", "contract", "gold", "publish"):
            _run_step(step)

    need_docs = False
    try:
        q_req = urllib.request.Request(
            "http://127.0.0.1:28107/collections/docs",
            headers={"api-key": qdrant_key},
        )
        with urllib.request.urlopen(q_req, timeout=10) as resp:
            info = json.load(resp)
            if (info.get("result") or {}).get("points_count", 0) == 0:
                need_docs = True
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            need_docs = True
        else:
            raise

    if need_docs:
        for step in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
            _run_step(step)


def up():
    checks = {
        ".llm.env": [Path(".llm.env")],
        "register-cdc script": [Path("data/debezium/register.sh"), Path("data/register-cdc.sh")],
        "Airflow DAGs": [Path("airflow/dags")],
        "pipeline/Dockerfile": [Path("pipeline/Dockerfile")],
        "data/seed_db.py": [Path("data/seed_db.py")],
        "gateway/litellm.yaml": [Path("gateway/litellm.yaml")],
        "agent/agent-api/Dockerfile": [Path("agent/agent-api/Dockerfile")],
        "agent/sandbox-runner/Dockerfile": [Path("agent/sandbox-runner/Dockerfile")],
    }
    for app in ("mcp-data", "mcp-knowledge", "mcp-actions", "research-agent"):
        checks[f"gateway/{app}/Dockerfile"] = [Path(f"gateway/{app}/Dockerfile")]

    missing = [label for label, candidates in checks.items() if not any(p.exists() for p in candidates)]
    if missing:
        raise SystemExit("Thiếu đầu vào tích hợp: " + ", ".join(missing))

    values = init()
    core()

    compose("--profile", "init", "build", "seed-data")
    compose("--profile", "init", "run", "--rm", "--no-deps", "seed-data")

    compose("up", "-d", "--wait", "kafka", "connect")
    compose("--profile", "init", "run", "--rm", "--no-deps", "register-cdc")

    compose("up", "-d", "--wait", "--build", "litellm")
    _ensure_litellm_virtual_keys(values)

    init_airflow(values)

    services = subprocess.check_output(
        ["docker", "compose", "config", "--services"], text=True
    ).splitlines()
    compose("up", "-d", "--wait", "--build", *services)
    _bootstrap_lakehouse(values)


def _authenticated_json(url: str, user: str, password: str):
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()
    request = urllib.request.Request(url, headers={"Authorization": f"Basic {auth}"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def _agent_thread_exists(session_id, values):
    username, _, thread = (session_id or "").partition(":")
    if username not in ("analyst", "viewer") or not thread:
        return False
    base = "http://127.0.0.1:28101"
    login = urllib.request.Request(
        base + "/auth/login",
        data=json.dumps({"username": username, "password": values[username.upper() + "_PASSWORD"]}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(login, timeout=10) as response:
        token = json.load(response)["access_token"]
    request = urllib.request.Request(base + "/threads/" + urllib.parse.quote(thread, safe=""),
                                     headers={"Authorization": "Bearer " + token})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            checkpoint = json.load(response)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return False
        raise
    return checkpoint.get("thread_id") == thread and checkpoint.get("messages", 0) > 0


def verify():
    compose("config", "--quiet")
    values = _read_env()
    services = subprocess.check_output(
        ["docker", "compose", "config", "--services"], text=True
    ).splitlines()
    assert len(services) == 22, f"Expected 22 services in default profile, got {len(services)}"

    # CP1: Postgres + pgvector + wal_level=logical + least privilege + publication
    compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "postgres",
        "-d",
        "capstone",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        "DO $$ BEGIN "
        "IF current_setting('wal_level') <> 'logical' "
        "OR NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname='vector') "
        "OR NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname='day28_publication') "
        "OR NOT has_table_privilege('agent_app', 'erp.credit_requests', 'INSERT') "
        "OR has_table_privilege('agent_app', 'erp.credit_requests', 'UPDATE') "
        "OR has_table_privilege('agent_app', 'erp.credit_requests', 'DELETE') "
        "THEN RAISE EXCEPTION 'CP1 Postgres check failed'; END IF; END $$;",
    )

    # CP1: MinIO 3 buckets
    compose("exec", "-T", "minio", "mcli", "stat", "platform/lake", "platform/artifacts", "platform/langfuse")

    # CP1: Qdrant rejects unauthenticated & accepts API key
    qdrant_unauth_code = 0
    try:
        urllib.request.urlopen("http://127.0.0.1:28107/collections", timeout=5)
    except urllib.error.HTTPError as exc:
        qdrant_unauth_code = exc.code
    assert qdrant_unauth_code in (401, 403), f"Qdrant must reject missing api-key, got {qdrant_unauth_code}"
    q_req = urllib.request.Request(
        "http://127.0.0.1:28107/collections",
        headers={"api-key": values["QDRANT_API_KEY"]},
    )
    with urllib.request.urlopen(q_req, timeout=5) as q_res:
        assert q_res.status == 200

    # CP1: vllm-embedding 384-dim multilingual vector
    compose(
        "exec",
        "-T",
        "vllm-embedding",
        "python3",
        "-c",
        "import json, urllib.request; "
        "req=urllib.request.Request('http://localhost:8000/v1/embeddings', "
        "data=json.dumps({'model':'embed','input':'chính sách tín dụng'}).encode(), "
        "headers={'Content-Type':'application/json'}); "
        "r=json.loads(urllib.request.urlopen(req, timeout=60).read()); "
        "assert len(r['data'][0]['embedding']) == 384",
    )

    # CP6: Prometheus config + SLO rule unit tests
    compose("exec", "-T", "prometheus", "promtool", "check", "config", "/etc/prometheus/prometheus.yml")
    compose("exec", "-T", "-w", "/etc/prometheus", "prometheus", "promtool", "test", "rules", "slo.test.yml")

    with urllib.request.urlopen("http://127.0.0.1:28106/api/v1/targets", timeout=5) as res:
        targets = json.load(res)["data"]["activeTargets"]
    for target in sorted(targets, key=lambda t: t["labels"]["job"]):
        print(target["labels"]["job"], target["health"])
    checks = [len(targets) == 10 and all(t["health"] == "up" for t in targets)]

    dashboard = _authenticated_json(
        "http://127.0.0.1:28105/api/dashboards/uid/day28",
        "admin",
        values["GRAFANA_PASSWORD"],
    )
    panels = dashboard["dashboard"]["panels"]
    populated = 0
    for panel in panels:
        query = urllib.parse.urlencode({"query": panel["targets"][0]["expr"]})
        with urllib.request.urlopen("http://127.0.0.1:28106/api/v1/query?" + query, timeout=10) as response:
            rows = json.load(response)["data"]["result"]
        if any(math.isfinite(float(row["value"][1])) for row in rows):
            populated += 1
    print(f"Grafana: {populated}/{len(panels)} panels with samples")
    checks.append(len(panels) >= 12 and populated >= 12)

    with urllib.request.urlopen("http://127.0.0.1:28109/api/public/health", timeout=5) as lf_health:
        assert lf_health.status == 200
    user, password = values["LANGFUSE_PUBLIC_KEY"], values["LANGFUSE_SECRET_KEY"]
    endpoint = "http://127.0.0.1:28109/api/public/traces"
    traces = _authenticated_json(endpoint + "?name=agent-chat&limit=5", user, password)["data"]
    tool_span = False
    agent_ready = any(t["labels"]["job"] == "agent-api" and t["health"] == "up" for t in targets)
    for tr in traces if agent_ready else []:
        detail = _authenticated_json(endpoint + "/" + urllib.parse.quote(tr["id"]), user, password)
        observations = detail.get("observations", [])
        if any(
            o.get("type") in ("TOOL", "SPAN") and ("tool" in o.get("type", "").lower() or o.get("type") == "TOOL" or "tool" in o.get("name", "").lower() or o.get("name", "") in (
                "describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage",
                "search_documents", "get_document", "create_credit_request", "run_python", "ask_research_agent"
            ))
            for o in observations
        ) and _agent_thread_exists(detail.get("sessionId"), values):
            tool_span = True
            break
    print(f"Langfuse agent-chat with tool span: {tool_span}")
    checks.append(tool_span)
    if not all(checks):
        raise SystemExit("CP6 tích hợp chưa đủ 10/10 target, >=12 panel có dữ liệu hoặc trace agent-chat (cần ghép đủ các nhánh và chạy make test).")


def _check_no_secrets_in_logs():
    values = _read_env()
    secret_values = [
        val for key, val in values.items()
        if val and len(val) >= 24 and ("PASSWORD" in key or "SECRET" in key or "KEY" in key or "TOKEN" in key)
    ]
    if Path(".llm.env").is_file():
        for line in Path(".llm.env").read_text(encoding="utf-8-sig").splitlines():
            if line and not line.startswith("#") and "=" in line:
                name, val = line.split("=", 1)
                if any(word in name.upper() for word in ("KEY", "SECRET", "PASSWORD", "TOKEN")) and len(val.strip()) >= 16:
                    secret_values.append(val.strip())
    logs = subprocess.check_output(
        ["docker", "compose", "logs", "--no-color", "--tail=500"],
        text=True,
        stderr=subprocess.STDOUT,
        errors="replace",
    )
    for sec in secret_values:
        if sec in logs:
            raise SystemExit("Phát hiện bí mật/khóa xuất hiện trong container logs!")
    key_pattern = "sk" + "-or-v1-[A-Za-z0-9]{20,}"
    if re.search(key_pattern, logs):
        raise SystemExit("Phát hiện API key nhà cung cấp mô hình trong container logs!")


def test():
    candidates = [
        ([sys.executable, "tests/acceptance.py"], Path("tests/acceptance.py")),
        ([sys.executable, "-m", "pytest", "-q", "tests/test_acceptance.py"], Path("tests/test_acceptance.py")),
    ]
    for cmd, path in candidates:
        if path.is_file():
            subprocess.run(cmd, check=True)
            _check_no_secrets_in_logs()
            return
    raise SystemExit("Thiếu tests/acceptance.py (hoặc tests/test_acceptance.py) của nhánh agent (issue #5)")


if __name__ == "__main__":
    actions = {
        "init": init,
        "models": models,
        "core": core,
        "obs": obs,
        "up": up,
        "verify": verify,
        "test": test,
        "status": lambda: compose("ps", "-a"),
        "stop": lambda: compose("stop"),
        "down": lambda: compose("down"),
    }
    if len(sys.argv) < 2 or sys.argv[1] not in actions:
        raise SystemExit(f"Cách dùng: python platform/manage.py {{{'|'.join(actions)}}}")
    actions[sys.argv[1]]()

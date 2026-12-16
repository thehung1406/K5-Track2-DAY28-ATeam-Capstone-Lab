"""Hardened disposable-container Python sandbox runner."""

from __future__ import annotations

import hmac
import os
import time
from typing import Any

import docker
from docker.errors import APIError, DockerException, NotFound
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

SANDBOX_IMAGE = os.getenv("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT = float(os.getenv("SANDBOX_TIMEOUT", "10"))
SANDBOX_MEM_LIMIT = os.getenv("SANDBOX_MEM_LIMIT", "128m")
SANDBOX_PIDS_LIMIT = int(os.getenv("SANDBOX_PIDS_LIMIT", "64"))
SANDBOX_NANO_CPUS = int(os.getenv("SANDBOX_NANO_CPUS", "500000000"))
MAX_STDOUT = 4000
MAX_STDERR = 2000

SANDBOX_RUNS = Counter(
    "day28_sandbox_runs_total",
    "Total Python sandbox executions by outcome",
    ["outcome"],
)

app = FastAPI(title="vin-day28-sandbox-runner", version="1.0.0")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


def _require_token(authorization: str | None = Header(default=None)) -> None:
    expected = os.environ.get("SANDBOX_TOKEN", "")
    if not expected:
        raise HTTPException(status_code=500, detail="SANDBOX_TOKEN not configured")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="unauthorized")
    provided = authorization[7:].strip()
    if not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(status_code=401, detail="unauthorized")


def _docker_client() -> docker.DockerClient:
    return docker.from_env()


def _detect_runtime(client: docker.DockerClient) -> tuple[str | None, str]:
    info = client.info()
    runtimes = info.get("Runtimes") or {}
    if "runsc" in runtimes:
        return "runsc", "runsc"
    default_rt = str(info.get("DefaultRuntime") or "runc")
    return None, default_rt


def _build_container_kwargs(code: str, runtime: str | None) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "image": SANDBOX_IMAGE,
        "command": ["python", "-I", "-c", code],
        "network_mode": "none",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "user": "65534:65534",
        "pids_limit": SANDBOX_PIDS_LIMIT,
        "mem_limit": SANDBOX_MEM_LIMIT,
        "memswap_limit": SANDBOX_MEM_LIMIT,
        "nano_cpus": SANDBOX_NANO_CPUS,
        "tmpfs": {"/tmp": "rw,noexec,nosuid,size=32m"},
        "log_config": {"type": "json-file", "config": {"max-size": "1m", "max-file": "1"}},
        "environment": {"PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp"},
        "detach": True,
        "stdin_open": False,
        "tty": False,
    }
    if runtime:
        kwargs["runtime"] = runtime
    return kwargs


def _read_bounded_logs(container: Any, *, stdout: bool, stderr: bool, max_chars: int) -> str:
    max_bytes = max_chars * 4
    chunks: list[bytes] = []
    total = 0
    stream = container.logs(stdout=stdout, stderr=stderr, stream=True)
    try:
        for chunk in stream:
            if not chunk:
                continue
            remaining = max_bytes - total
            if remaining <= 0:
                break
            chunks.append(chunk[:remaining])
            total += min(len(chunk), remaining)
            if total >= max_bytes:
                break
    finally:
        close = getattr(stream, "close", None)
        if callable(close):
            close()
    return b"".join(chunks).decode("utf-8", errors="replace")[:max_chars]


def _execute_in_sandbox(code: str, timeout: float = SANDBOX_TIMEOUT) -> dict[str, Any]:
    client = _docker_client()
    chosen_runtime, fallback_runtime = _detect_runtime(client)
    container = None
    started = time.monotonic()
    timed_out = False
    exit_code = -1
    oom_killed = False
    actual_runtime = chosen_runtime or fallback_runtime

    try:
        container = client.containers.create(**_build_container_kwargs(code, chosen_runtime))
        container.start()
        try:
            wait_res = container.wait(timeout=timeout)
            exit_code = int(wait_res.get("StatusCode", 1))
        except Exception:
            # Wait raises requests ReadTimeout/ConnectionError when timeout expires.
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except (NotFound, APIError):
                pass
            try:
                container.wait(timeout=5)
            except Exception:
                pass

        try:
            container.reload()
            attrs = container.attrs or {}
            state = attrs.get("State") or {}
            host_cfg = attrs.get("HostConfig") or {}
            oom_killed = bool(state.get("OOMKilled", False))
            actual_runtime = str(host_cfg.get("Runtime") or actual_runtime)
            if not timed_out and "ExitCode" in state:
                exit_code = int(state["ExitCode"])
        except (NotFound, APIError):
            pass

        try:
            stdout = _read_bounded_logs(container, stdout=True, stderr=False, max_chars=MAX_STDOUT)
            stderr = _read_bounded_logs(container, stdout=False, stderr=True, max_chars=MAX_STDERR)
        except (NotFound, APIError):
            stdout, stderr = "", ""

        elapsed = round(time.monotonic() - started, 3)
        return {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "stdout": stdout,
            "stderr": stderr,
            "oom_killed": oom_killed,
            "runtime": actual_runtime,
            "seconds": elapsed,
        }
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except (NotFound, APIError):
                pass
        try:
            client.close()
        except Exception:
            pass


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics", dependencies=[Depends(_require_token)])
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(_require_token)])
def probe() -> dict[str, str]:
    try:
        res = _execute_in_sandbox("import platform; print(platform.release())", timeout=10.0)
    except DockerException as exc:
        raise HTTPException(status_code=503, detail=f"sandbox probe failed: {type(exc).__name__}") from exc
    kernel = res["stdout"].strip() or "unknown"
    return {"kernel": kernel, "runtime": res["runtime"]}


@app.post("/run", dependencies=[Depends(_require_token)])
def run_code(body: RunRequest) -> dict[str, Any]:
    if not body.code.strip():
        raise HTTPException(status_code=422, detail="code must not be blank")
    try:
        result = _execute_in_sandbox(body.code, timeout=SANDBOX_TIMEOUT)
    except DockerException as exc:
        SANDBOX_RUNS.labels(outcome="error").inc()
        raise HTTPException(status_code=503, detail=f"sandbox execution error: {type(exc).__name__}") from exc

    if result["timed_out"]:
        SANDBOX_RUNS.labels(outcome="timeout").inc()
    elif result["exit_code"] == 0 and not result["oom_killed"]:
        SANDBOX_RUNS.labels(outcome="ok").inc()
    else:
        SANDBOX_RUNS.labels(outcome="error").inc()
    return result

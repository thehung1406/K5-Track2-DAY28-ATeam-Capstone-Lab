"""Shared helpers for CP2/CP3 verification scripts."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_dotenv_if_present(env_path: Path | None = None) -> None:
    """Load key=value pairs from .env into os.environ without overwriting existing vars."""
    path = env_path or (ROOT / ".env")
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def compose_base_cmd() -> list[str]:
    """Resolve docker compose command for merged platform stack or standalone data stack."""
    override = os.getenv("COMPOSE_FILES", "").strip()
    if override:
        cmd = ["docker", "compose"]
        for item in override.split(","):
            item = item.strip()
            if item:
                cmd.extend(["-f", item])
        return cmd

    if (ROOT / "compose.yaml").is_file() or (ROOT / "docker-compose.yml").is_file():
        return ["docker", "compose"]

    return [
        "docker",
        "compose",
        "-f",
        str(ROOT / "compose.data.standalone.yml"),
        "-f",
        str(ROOT / "compose.data.yml"),
    ]


def pg_exec(sql: str, db: str = "capstone") -> str:
    """Execute SQL inside the postgres container without requiring host port 5432."""
    pg_user = os.getenv("POSTGRES_USER", os.getenv("PG_ADMIN_USER", "postgres"))
    cmd = compose_base_cmd() + [
        "exec",
        "-T",
        "postgres",
        "psql",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        pg_user,
        "-d",
        db,
        "-tAc",
        sql,
    ]
    res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
    return res.stdout.strip()


def kafka_exec(shell_cmd: str) -> str:
    """Execute a shell command inside the kafka container via docker compose."""
    cmd = compose_base_cmd() + ["exec", "-T", "kafka", "/bin/sh", "-c", shell_cmd]
    res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
    return res.stdout.strip()

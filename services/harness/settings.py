"""Чистые настройки экземпляра, закреплённая удалённая среда."""

import asyncio
import json
import os
import sys
from pathlib import Path

from services.common.processes import read_bounded, stop_group

CODEX_EXECUTABLE = "/usr/local/bin/codex"
CODEX_VERSION_TIMEOUT_S = 10
VERSION = "0.159.3"
COMMIT = "01fc69f4026735edfdf6789820549727a4867b11"
OWNER_ENV = "EVAL_STAND_ATTEMPT_OWNER"
ROUTING_FILES = ("config.toml", "environments.toml", "models.json")


def _load_model_efforts() -> dict[str, str]:
    path = Path(__file__).resolve().parents[2] / "config/codex-models.json"
    efforts = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(efforts, dict) or any(
        not model.strip()
        or effort
        not in ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")
        for model, effort in efforts.items()
    ):
        raise ValueError(f"Недопустимый уровень reasoning в {path}")
    return efforts


_MODEL_EFFORTS = _load_model_efforts()


def reasoning_effort(model: str) -> str:
    return _MODEL_EFFORTS.get(model, "medium")


async def verify_codex_version() -> str:
    process: asyncio.subprocess.Process | None = None
    reader: asyncio.Task[tuple[bytes, bool]] | None = None
    try:
        async with asyncio.timeout(CODEX_VERSION_TIMEOUT_S):
            process = await asyncio.create_subprocess_exec(
                CODEX_EXECUTABLE,
                "--version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                start_new_session=True,
                env={"PATH": "/usr/local/bin:/usr/bin:/bin"},
            )
            assert process.stdout
            reader = asyncio.create_task(read_bounded(process.stdout, 1024))
            await process.wait()
            output, truncated = await reader
    finally:
        if process is not None:
            try:
                if not await stop_group(process):
                    raise RuntimeError("codex_version_probe_cleanup_unconfirmed")
            finally:
                if reader is not None:
                    reader.cancel()
                    await asyncio.gather(reader, return_exceptions=True)
    assert process is not None
    version_line = output.strip()
    if (
        process.returncode != 0
        or truncated
        or version_line != f"codex-cli {VERSION}".encode()
    ):
        raise ValueError("unsupported_codex_version")
    return version_line.removeprefix(b"codex-cli ").decode("ascii")


def _write_setting(path: Path, data: str) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.write(data)


def configure(
    home: Path,
    *,
    manager_url: str,
    manager_token: str,
    project_id: str,
    handle: str,
    run_id: str,
    proxy_url: str,
    inference_token: str,
    model: str,
    session_id: str,
    reuse_home: bool = False,
) -> dict[str, str]:
    if not reuse_home:
        home.mkdir(parents=True, exist_ok=False, mode=0o700)
    quote = json.dumps
    relay_env = {
        "MANAGER_TUNNEL_URL": manager_url,
        "MANAGER_TOKEN": manager_token,
        "PROJECT_ID": project_id,
        "SANDBOX_HANDLE": handle,
        "RUN_ID": run_id,
        "SANDBOX_SESSION_ID": session_id,
        "PYTHONPATH": str(Path(__file__).resolve().parents[2]),
    }
    env_toml = [
        "include_local = false",
        'default = "sandbox"',
        "[[environments]]",
        'id = "sandbox"',
        f"program = {quote(sys.executable)}",
        'args = ["-m", "services.harness.relay"]',
        f"cwd = {quote(str(home))}",
        "initialize_timeout_sec = 30",
        "[environments.env]",
        *(f"{key} = {quote(value)}" for key, value in relay_env.items()),
    ]
    _write_setting(home / "environments.toml", "\n".join(env_toml) + "\n")
    config = [
        f"model = {quote(model)}",
        f"model_reasoning_effort = {quote(reasoning_effort(model))}",
        'model_provider = "stand"',
        'approval_policy = "never"',
        'web_search = "disabled"',
        "[shell_environment_policy]",
        'inherit = "none"',
        "[shell_environment_policy.set]",
        'PATH = "/usr/local/bin:/usr/bin:/bin"',
        'HOME = "/nonexistent"',
        "[model_providers.stand]",
        'name = "stand"',
        f"base_url = {quote(proxy_url)}",
        'env_key = "STAND_INFERENCE_TOKEN"',
        'wire_api = "responses"',
        "requires_openai_auth = false",
        "supports_websockets = false",
        "request_max_retries = 0",
        "stream_max_retries = 0",
        "stream_idle_timeout_ms = 610000",
        "[features]",
        "unified_exec = true",
        "multi_agent = false",
        "hooks = false",
        "goals = false",
        "apps = false",
        "plugins = false",
        "skill_mcp_dependency_install = false",
        "[tools.experimental_request_user_input]",
        "enabled = false",
    ]
    catalog = home / "models.json"
    _write_setting(catalog, json.dumps({"models": [sandbox_model(model)]}))
    config.insert(0, f"model_catalog_json = {quote(str(catalog))}")
    _write_setting(home / "config.toml", "\n".join(config) + "\n")
    return {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": str(home),
        "CODEX_HOME": str(home),
        "STAND_INFERENCE_TOKEN": inference_token,
    }


def sandbox_model(model: str) -> dict:
    """Каталог инструментов харнесса: прямой exec без Node/code-mode runtime.

    Model id остаётся исходным; поля выбора инструментов — API Codex 0.159.3.
    Системная инструкция относится к стенду, а не к desktop-среде upstream.
    """
    effort = reasoning_effort(model)
    return {
        "slug": model,
        "display_name": model,
        "description": None,
        "default_reasoning_level": effort,
        "supported_reasoning_levels": [
            {"effort": effort, "description": f"{effort.capitalize()} reasoning effort"}
        ],
        "shell_type": "unified_exec",
        "tool_mode": "direct",
        "use_responses_lite": False,
        "node_repl_disabled": True,
        "visibility": "list",
        "supported_in_api": True,
        "priority": 1,
        "availability_nux": None,
        "upgrade": None,
        "support_verbosity": False,
        "default_verbosity": None,
        "apply_patch_tool_type": "freeform",
        "truncation_policy": {"mode": "bytes", "limit": 10000},
        "experimental_supported_tools": [],
        "include_apps_usage_instructions": False,
        "model_messages": {
            "instructions_template": "Выполни задание штатными инструментами выбранной среды. Не выбирай другую среду."
        },
    }


def bind_recovery_owner(home: Path, nonce: str) -> None:
    """Явные markers relay, независимо от наследования окружения upstream."""
    with (home / "environments.toml").open("a") as stream:
        stream.write("CODEX_HOME = " + json.dumps(str(home.absolute())) + "\n")
        stream.write(f"{OWNER_ENV} = {json.dumps(nonce)}\n")

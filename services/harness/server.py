"""Жизненный цикл активных turn и восстановление контекста сессий."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path

from aiohttp import web

from contracts import ContractError
from contracts.mounted import VERSION as WIRE_VERSION
from contracts.mounted import validate_mounted
from contracts.tool_evidence import CommandEvidenceRule, parse_command_evidence_rule
from contracts.validation import is_storage_id
from services.common import MOUNTED_SESSION_SLOTS, mounted_session_slots
from services.common.http import authenticated, read_json
from services.harness.adapter import Adapter
from services.harness.recovery import HarnessRecovery, RecoveryError
from services.harness.settings import (
    COMMIT,
    OWNER_ENV,
    bind_recovery_owner,
    configure,
    verify_codex_version,
)


@dataclass
class MountedChat:
    binding: tuple[str, str, str]
    thread_id: str | None = None


def mounted_launch(data: dict) -> tuple[str, str, CommandEvidenceRule | None]:
    if (
        not isinstance(data, dict)
        or data.keys()
        != {
            "version",
            "request",
            "project_id",
            "handle",
            "proxy_url",
            "inference_token",
            "model",
            "command_evidence_rule",
        }
        or data["version"] != WIRE_VERSION
        or any(
            not isinstance(value, str) or not value
            for key, value in data.items()
            if key not in {"request", "command_evidence_rule"}
        )
    ):
        raise web.HTTPBadRequest(text="invalid_mounted_launch")
    launch = data["request"]
    if not isinstance(launch, dict) or launch.keys() != {
        "version",
        "session_id",
        "run_id",
        "prompt",
        "timeout_s",
    }:
        raise web.HTTPBadRequest(text="invalid_mounted_launch")
    try:
        validate_mounted(
            "manager_turn",
            {
                **{
                    key: launch[key]
                    for key in ("version", "session_id", "run_id", "timeout_s")
                },
                **{key: data[key] for key in ("project_id", "handle")},
            },
        )
        validate_mounted(
            "run_start",
            {key: launch[key] for key in ("version", "run_id", "prompt", "timeout_s")},
        )
        raw_rule = data["command_evidence_rule"]
        rule = None if raw_rule is None else parse_command_evidence_rule(raw_rule)
    except ValueError as error:
        raise web.HTTPBadRequest(text="invalid_mounted_launch") from error
    if not is_storage_id(data["project_id"]):
        raise web.HTTPBadRequest(text="invalid_mounted_launch")
    fingerprint_fields = {key: value for key, value in data.items() if key != "version"}
    if rule is None:
        del fingerprint_fields["command_evidence_rule"]
    encoded = json.dumps(
        fingerprint_fields, sort_keys=True, separators=(",", ":")
    ).encode()
    return launch["session_id"], hashlib.sha256(encoded).hexdigest(), rule


def create_app(
    token: str,
    state: Path,
    manager_url: str,
    manager_token: str,
    *,
    mounted_state: Path = Path("/tmp/eval-stand-mounted-codex"),
    session_slots: int | str = MOUNTED_SESSION_SLOTS,
) -> web.Application:
    slot_limit = mounted_session_slots(session_slots)
    harness_provenance = {"name": "codex", "commit": COMMIT}
    state = state.absolute()
    app = web.Application(
        middlewares=[authenticated(token, version=WIRE_VERSION)],
        client_max_size=2_500_000,
    )
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    recovery = HarnessRecovery(state, mounted_state=mounted_state)
    active: dict[str, tuple[Adapter, asyncio.Task[None], str]] = {}
    recent_messages: OrderedDict[tuple[str, str], list[dict[str, str]]] = OrderedDict()
    chats: dict[str, MountedChat] = {}
    fenced_sessions: set[str] = set()
    # При сбое записи итог может сохраниться только в памяти.
    unreleased: dict[str, dict | None] = {}
    lock = asyncio.Lock()
    ready = False

    async def startup(application: web.Application) -> None:
        nonlocal ready
        restored = await recovery.reconcile()
        for run_id, status in restored.items():
            if not status["released"]:
                unreleased[run_id] = None
            # После перезапуска контекст чата недоступен.
            fenced_sessions.add(status["session_id"])
        harness_provenance["version"] = await verify_codex_version()
        ready = True

    async def run_attempt(
        adapter: Adapter,
        launch: dict,
        model: str,
        home: Path,
        env: dict,
        chat: MountedChat,
    ) -> None:
        run_id = launch["run_id"]
        observed_harness = {}
        try:
            try:
                result = await adapter.run(
                    launch["prompt"], model, home, env, launch["timeout_s"]
                )
            except Exception:
                await adapter.cancel()
                result = {
                    **adapter.snapshot(),
                    "execution_status": "transport_error",
                    "evidence_complete": False,
                }
            if messages := result.pop("messages", []):
                recent_messages[launch["session_id"], run_id] = messages
                if len(recent_messages) > 16:
                    recent_messages.popitem(last=False)
            if result.get("turn_id"):
                observed_harness["harness_provenance"] = harness_provenance
            result = await recovery.complete(run_id, {**result, **observed_harness})
        except (RecoveryError, OSError, ValueError):
            result = {
                **adapter.snapshot(),
                "done": True,
                "released": False,
                "evidence_complete": False,
                "cleanup_error": "harness_cleanup_unconfirmed",
                **observed_harness,
            }
            result.pop("messages", None)
        result.update(
            version=WIRE_VERSION, run_id=run_id, session_id=launch["session_id"]
        )
        async with lock:
            if result["released"] and result.get("continuation_safe") is True:
                chat.thread_id = result["thread_id"]
            else:
                fenced_sessions.add(launch["session_id"])
            if not result["released"]:
                unreleased[run_id] = result
            active.pop(run_id, None)

    async def health(request: web.Request) -> web.Response:
        usable = ready and not unreleased
        busy = not usable or len(active) >= slot_limit
        return web.json_response(
            {
                "version": WIRE_VERSION,
                "status": "ready" if usable else "blocked",
                "ready": usable and not busy,
                "busy": busy,
            },
            status=200 if usable else 503,
        )

    async def launch(request: web.Request) -> web.Response:
        data = await read_json(request)
        session_id, fingerprint, rule = mounted_launch(data)
        launch = data["request"]
        run_id = launch["run_id"]
        async with lock:
            saved = _receipt(run_id)
            if saved is not None:
                if (saved.get("session_id"), saved.get("request_fingerprint")) != (
                    session_id,
                    fingerprint,
                ):
                    raise web.HTTPConflict(text="run_conflict")
                return web.json_response(
                    {"version": WIRE_VERSION, "run_id": run_id, "accepted": True}
                )
            if (
                not ready
                or unreleased
                or len(active) >= slot_limit
                or run_id in active
                or any(session_id == scope for _, _, scope in active.values())
            ):
                raise web.HTTPConflict(text="busy")
            if session_id in fenced_sessions or recovery.session_closed(session_id):
                return web.json_response(
                    {"version": WIRE_VERSION, "error": "harness_context_unavailable"},
                    status=409,
                )
            chat = chats.get(session_id)
            binding = (data["project_id"], data["handle"], data["model"])
            if chat is not None and chat.binding != binding:
                return web.json_response(
                    {"version": WIRE_VERSION, "error": "harness_context_unavailable"},
                    status=409,
                )
            registered = False
            try:
                home, nonce = recovery.begin_attempt(run_id, session_id, fingerprint)
                registered = True
                secrets = (token, manager_token, data["inference_token"], nonce)
                thread_id = chat.thread_id if chat is not None else None
                env = configure(
                    home,
                    manager_url=manager_url,
                    manager_token=manager_token,
                    project_id=data["project_id"],
                    handle=data["handle"],
                    run_id=run_id,
                    proxy_url=data["proxy_url"],
                    inference_token=data["inference_token"],
                    model=data["model"],
                    session_id=session_id,
                    reuse_home=chat is not None,
                )
                bind_recovery_owner(home, nonce)
                adapter = Adapter(
                    secrets=secrets,
                    resume_thread_id=thread_id,
                    command_evidence_rule=rule,
                )
            except (RecoveryError, OSError, ValueError) as error:
                unreleased[run_id] = None
                fenced_sessions.add(session_id)
                if registered:
                    result = await recovery.complete(
                        run_id, {"execution_status": "transport_error"}
                    )
                    if result["released"]:
                        del unreleased[run_id]
                raise web.HTTPServiceUnavailable(
                    text="harness_registration_failed"
                ) from error
            env[OWNER_ENV] = nonce
            if chat is None:
                chat = chats[session_id] = MountedChat(binding)
            task = asyncio.create_task(
                run_attempt(adapter, launch, data["model"], home, env, chat)
            )
            active[run_id] = (adapter, task, session_id)
        return web.json_response(
            {"version": WIRE_VERSION, "run_id": run_id, "accepted": True}, status=202
        )

    def _receipt(run_id: str) -> dict | None:
        try:
            return recovery.status(run_id)
        except RecoveryError as error:
            raise web.HTTPServiceUnavailable(
                text="harness_status_unconfirmed"
            ) from error

    def session_scope(request: web.Request) -> str:
        session_id = request.match_info["session_id"]
        try:
            validate_mounted("id", session_id)
            if "run_id" in request.match_info:
                validate_mounted("id", request.match_info["run_id"])
        except ContractError as error:
            raise web.HTTPNotFound(text="unknown_run") from error
        return session_id

    async def status(request: web.Request) -> web.Response:
        scoped_session = session_scope(request)
        run_id = request.match_info["run_id"]
        if (failed := unreleased.get(run_id)) is not None:
            snapshot = failed.copy()
        elif pair := active.get(run_id):
            adapter, _, session_id = pair
            snapshot = {
                **adapter.snapshot(),
                "done": False,
                "released": False,
                "version": WIRE_VERSION,
                "run_id": run_id,
                "session_id": session_id,
                "cleanup_error": None,
            }
        else:
            saved = _receipt(run_id)
            if saved is None:
                raise web.HTTPNotFound(text="unknown_run")
            snapshot = {**saved}
        if snapshot.get("session_id") != scoped_session:
            raise web.HTTPNotFound(text="unknown_run")
        snapshot.pop("request_fingerprint", None)
        messages = recent_messages.get((scoped_session, run_id), [])
        snapshot.setdefault("messages", messages)
        return web.json_response(snapshot)

    async def cancel(request: web.Request) -> web.Response:
        if await read_json(request) != {"version": WIRE_VERSION}:
            raise web.HTTPBadRequest(text="invalid_mounted_cancel")
        scoped_session = session_scope(request)
        run_id = request.match_info["run_id"]
        pair = active.get(run_id)
        if pair is not None and pair[2] == scoped_session:
            await pair[0].cancel()
        return await status(request)

    async def close_session(request: web.Request) -> web.Response:
        session_id = session_scope(request)
        async with lock:
            if any(session_id == scope for _, _, scope in active.values()):
                raise web.HTTPConflict(text="run_active")
            fenced_sessions.add(session_id)
            chats.pop(session_id, None)
            for key in tuple(recent_messages):
                if key[0] == session_id:
                    del recent_messages[key]
            try:
                recovery.close_session(session_id)
            except (RecoveryError, OSError):
                return web.json_response(
                    {"version": WIRE_VERSION, "error": "cleanup_failed"}, status=503
                )
            fenced_sessions.discard(session_id)
        return web.json_response({"version": WIRE_VERSION, "cleanup_status": "success"})

    async def shutdown(application: web.Application) -> None:
        nonlocal ready
        ready = False
        attempts = list(active.values())
        async with asyncio.timeout(90):
            for adapter, _, _ in attempts:
                await adapter.cancel()
            await asyncio.gather(
                *(task for _, task, _ in attempts), return_exceptions=True
            )

    app.add_routes(
        [
            web.get("/health", health),
            web.post("/v1/runs", launch),
            web.get("/v1/sessions/{session_id}/runs/{run_id}", status),
            web.post("/v1/sessions/{session_id}/runs/{run_id}/cancel", cancel),
            web.delete("/v1/sessions/{session_id}", close_session),
        ]
    )
    app.on_startup.append(startup)
    app.on_shutdown.append(shutdown)
    return app


if __name__ == "__main__":
    web.run_app(
        create_app(
            os.environ["HARNESS_TOKEN"],
            Path(os.environ.get("HARNESS_STATE", "/state")),
            os.environ["MANAGER_TUNNEL_URL"],
            os.environ["MANAGER_TOKEN"],
            session_slots=os.environ.get(
                "MOUNTED_SESSION_SLOTS", str(MOUNTED_SESSION_SLOTS)
            ),
        ),
        port=8083,
        access_log=None,
    )

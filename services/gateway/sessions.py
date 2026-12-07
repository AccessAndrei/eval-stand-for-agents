"""Владение рабочей сессией и устойчивые переходы к подключённой папке."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import math
import re
import secrets
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import asdict, dataclass, replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from weakref import WeakValueDictionary

from aiohttp import ClientError, web

from contracts import ContractError
from contracts.mounted import VERSION, mounted_validator, validate_mounted
from contracts.validation import validate_provider_snapshot
from services.common.http import read_json
from services.common.storage import StorageBudgetExceeded, encode, sync_directory
from services.gateway.clients import Client, RemoteError

if TYPE_CHECKING:
    from .mounted_runs import MountedRuns
    from .runtime import Runtime

SESSION_ID = re.compile(r"[a-f0-9]{32}")
MANAGER_HANDLE = re.compile(r"[a-f0-9]{48}")
OWNER_HEADER = "X-Session-Proof"
SESSION_RESERVE_BYTES = 128 * 1024
SESSION_CLOSE_TIMEOUT = 80
SESSION_PREPARE_TIMEOUT = 120
WORKSPACE_READY_TIMEOUT = 15.0
WORKSPACE_READY_INTERVAL = 0.1
LOGGER = logging.getLogger(__name__)
ACTIVE_ENVIRONMENTS = {"ready", "executing", "quiescing", "collected"}


class SessionError(RuntimeError):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status, self.code = status, code


@web.middleware
async def session_errors(
    request: web.Request,
    handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
) -> web.StreamResponse:
    try:
        if request.method in {"GET", "HEAD", "DELETE"} and request.can_read_body:
            raise SessionError(400, "unexpected_request_body")
        return await handler(request)
    except SessionError as error:
        return web.json_response(
            {"version": VERSION, "error": error.code}, status=error.status
        )
    except StorageBudgetExceeded:
        return web.json_response(
            {"version": VERSION, "error": "storage_budget_exceeded"}, status=507
        )


@dataclass(frozen=True)
class MountedSession:
    session_id: str
    profile: str
    mode: str
    owner_digest: str
    fingerprint: str
    workspace_ref: str
    profile_snapshot: dict[str, Any]
    prepare_deadline: float
    state: str = "pending_mount"
    tunnel_fingerprint: str | None = None
    mount_requested: bool = False
    manager_handle: str | None = None
    cleanup_status: str = "not_started"
    mount_error: str | None = None
    cleanup_error: str | None = None
    admission_requested: bool = False
    admitted: bool = False

    def public(self) -> dict[str, Any]:
        return {
            "version": VERSION,
            "session_id": self.session_id,
            "profile": self.profile,
            "mode": self.mode,
            "state": self.state,
            "cleanup_status": self.cleanup_status,
            "errors": [
                {"stage": stage, "code": code}
                for stage, code in (
                    ("mount", self.mount_error),
                    ("cleanup", self.cleanup_error),
                )
                if code is not None
            ],
        }


def _digest(value: object) -> str:
    return hashlib.sha256(encode(value)).hexdigest()


def _proof(request: web.Request) -> str:
    proof = request.headers.get(OWNER_HEADER, "")
    if not mounted_validator("owner_proof").is_valid(proof):
        raise SessionError(404, "session_not_found")
    return hashlib.sha256(proof.encode("ascii")).hexdigest()


async def _body(request: web.Request) -> dict[str, Any]:
    try:
        body = await read_json(request)
    except ValueError as error:
        raise SessionError(400, "invalid_request") from error
    if not isinstance(body, dict):
        raise SessionError(400, "invalid_request")
    return body


def _ed25519(value: Any) -> str:
    if (
        not isinstance(value, str)
        or len(value) > 1024
        or "\n" in value
        or "\r" in value
    ):
        raise ValueError("invalid_ssh_key")
    kind, public, *_ = value.split(maxsplit=2)
    wire = base64.b64decode(public, validate=True)
    if (
        kind != "ssh-ed25519"
        or len(wire) != 51
        or not wire.startswith(b"\x00\x00\x00\x0bssh-ed25519\x00\x00\x00\x20")
    ):
        raise ValueError("invalid_ssh_key")
    return f"{kind} {base64.b64encode(wire).decode('ascii')}"


class MountedSessions:
    def __init__(
        self,
        runtime: Runtime,
        broker: Client,
        ssh_port: int,
    ) -> None:
        if not 1 <= ssh_port <= 65535:
            raise ValueError("invalid_workspace_ssh_port")
        self.disk = runtime.store.disk
        self.trace = runtime.trace
        self.root = runtime.store.path / ".mounted-sessions"
        self.root.mkdir(mode=0o700, exist_ok=True)
        # Устойчивая запись в подкаталоге опирается на его имя в общем томе.
        sync_directory(runtime.store.path)
        self.manager, self.broker, self.proxy = runtime.manager, broker, runtime.proxy
        self.project_id, self.ssh_port = runtime.project_id, ssh_port
        self.locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self.watched: set[str] = set()
        self.checks: dict[str, asyncio.Task[None]] = {}
        self.monitor: asyncio.Task[None] | None = None

    @contextmanager
    def _trace(
        self, record: MountedSession, operation: str, *, defer_start: bool = False
    ) -> Iterator[Callable[[str | None], None]]:
        started = time.monotonic()
        if not defer_start:
            self.trace.record(record.session_id, operation, outcome="started")
        outcome: str | None = "success"

        def finish(value: str | None) -> None:
            nonlocal outcome
            outcome = value

        try:
            yield finish
        except BaseException as error:
            if outcome is not None:
                outcome = "failed" if isinstance(error, Exception) else "interrupted"
            raise
        finally:
            if outcome is not None:
                if defer_start:
                    self.trace.record(
                        record.session_id, operation, started=started, outcome="started"
                    )
                written = self.trace.record(
                    record.session_id, operation, started=started, outcome=outcome
                )
                if written and operation == "session_close" and outcome == "success":
                    self.trace.release(record.session_id)

    def _lock(self, session_id: str) -> asyncio.Lock:
        lock = self.locks.get(session_id)
        if lock is None:
            lock = self.locks[session_id] = asyncio.Lock()
        return lock

    def _record(self, session_id: str) -> Path:
        return self.root / (session_id + ".json")

    def _load(self, session_id: str) -> MountedSession | None:
        try:
            data = json.loads(self._record(session_id).read_text())
        except FileNotFoundError:
            return None
        deadline = data.get("prepare_deadline") if isinstance(data, dict) else None
        if type(deadline) not in {int, float} or not 0 < deadline < math.inf:
            raise SessionError(503, "invalid_mounted_session")
        return MountedSession(**data)

    @staticmethod
    def _reservation(record: MountedSession) -> str:
        # Имя резерва должно сохраняться между записью и восстановлением сессии.
        return (
            "mounted-session-state-and-recovery-reservation-"
            f"{record.session_id}-{record.owner_digest}"
        )

    def _save(self, record: MountedSession) -> MountedSession:
        self.disk.write_reserved(
            self.disk.root / (self._reservation(record) + ".reserve"),
            self._record(record.session_id),
            asdict(record),
        )
        if record.state in {"pending_mount", "ready", "closing"} or (
            record.state == "failed" and record.cleanup_status != "failed"
        ):
            self.watched.add(record.session_id)
        else:
            self.watched.discard(record.session_id)
        return record

    def _accept(self, record: MountedSession) -> MountedSession:
        path = self._record(record.session_id)
        name = self._reservation(record)
        reserve = self.disk.root / (name + ".reserve")
        # Если первая запись оборвалась до commit, внешние ресурсы ещё не запрашивались.
        reserve.unlink(missing_ok=True)
        try:
            self.disk.reserve(name, SESSION_RESERVE_BYTES)
            self.trace.reserve(record.session_id)
            return self._save(record)
        except (OSError, StorageBudgetExceeded):
            if not path.exists():
                reserve.unlink(missing_ok=True)
                path.with_suffix(".json.pending").unlink(missing_ok=True)
                self.trace.release(record.session_id)
            raise

    def _change(self, record: MountedSession, **changes: Any) -> MountedSession:
        changed = replace(record, **changes)
        return record if changed == record else self._save(changed)

    def owned(self, request: web.Request) -> MountedSession:
        session_id = request.match_info.get("session_id", "")
        if not SESSION_ID.fullmatch(session_id):
            raise SessionError(404, "session_not_found")
        return self._check_owner(self._load(session_id), _proof(request))

    @staticmethod
    def _check_owner(record: MountedSession | None, digest: str) -> MountedSession:
        existing = record.owner_digest if record is not None else "0" * 64
        if not secrets.compare_digest(existing, digest) or record is None:
            raise SessionError(404, "session_not_found")
        return record

    @asynccontextmanager
    async def locked(self, request: web.Request) -> AsyncIterator[MountedSession]:
        record = self.owned(request)
        async with self._lock(record.session_id):
            yield self.owned(request)

    @staticmethod
    async def _remote(
        client: Client,
        component: str,
        method: str,
        path: str,
        data: dict[str, Any] | None = None,
        *,
        timeout: float = 15,
    ) -> dict[str, Any]:
        try:
            return await client.request(method, path, data, timeout)
        except RemoteError as error:
            if error.status == 507:
                raise SessionError(507, "storage_budget_exceeded") from error
            if component == "profile" and 400 <= error.status < 500:
                code = (
                    "auth_error"
                    if error.status in {401, 403} or error.code == "auth_error"
                    else "profile_incompatible"
                )
                raise SessionError(422, code) from error
            if error.status == 404:
                raise SessionError(404, f"{component}_not_found") from error
            if error.status == 409:
                code = "busy" if error.code == "busy" else f"{component}_conflict"
                raise SessionError(409, code) from error
            raise SessionError(502, f"{component}_unavailable") from error
        except (TimeoutError, ClientError, OSError, ValueError) as error:
            raise SessionError(502, f"{component}_unavailable") from error

    async def _preflight(self, profile: str) -> dict[str, Any]:
        reply = await self._remote(
            self.proxy, "profile", "GET", f"/v1/profiles/{profile}"
        )
        if (
            reply.get("compatible") is not True
            or reply.get("provider_profile") != profile
        ):
            raise SessionError(422, "profile_incompatible")
        snapshot = reply.get("provider_snapshot")
        try:
            validate_provider_snapshot(snapshot, profile)
        except ContractError as error:
            raise SessionError(502, "profile_invalid_reply") from error
        return snapshot

    def _validate_environment(
        self, record: MountedSession, reply: dict[str, Any]
    ) -> str:
        handle = reply.get("handle")
        if (
            reply.get("version") != VERSION
            or reply.get("session_id") != record.session_id
            or reply.get("project_id") != self.project_id
            or not isinstance(handle, str)
            or not MANAGER_HANDLE.fullmatch(handle)
            or (record.manager_handle is not None and record.manager_handle != handle)
        ):
            raise SessionError(502, "manager_invalid_reply")
        return handle

    def _observe(self, record: MountedSession, reply: dict[str, Any]) -> MountedSession:
        handle = self._validate_environment(record, reply)
        state = reply.get("state")
        if not isinstance(state, str):
            raise SessionError(502, "manager_invalid_reply")
        if state in ACTIVE_ENVIRONMENTS:
            return self._change(
                record, state="ready", manager_handle=handle, mount_error=None
            )
        if state in {"failed", "released"}:
            lost = record.state == "ready" or any(
                error.get("code") == "workspace_mount_lost"
                for error in reply.get("errors", [])
            )
            return self._change(
                record,
                state="failed",
                manager_handle=handle,
                mount_error="mount_lost" if lost else "mount_failed",
            )
        if state == "provisioning":
            return self._change(record, manager_handle=handle)
        raise SessionError(502, "manager_invalid_reply")

    async def _lookup(self, record: MountedSession) -> dict[str, Any] | None:
        try:
            return await self._remote(
                self.manager,
                "manager",
                "GET",
                f"/v1/environments/by-session/{record.session_id}",
                timeout=40,
            )
        except SessionError as error:
            if error.status != 404:
                raise
            return None

    async def _reconcile(
        self, record: MountedSession, runs: MountedRuns | None = None
    ) -> MountedSession:
        if not record.mount_requested or record.state not in {"pending_mount", "ready"}:
            return record
        reply = await self._lookup(record)
        if reply is not None:
            observed = self._observe(record, reply)
            if (
                runs is not None
                and reply["state"] == "executing"
                and any(
                    error.get("stage") == "execution"
                    and error.get("code") == "transport_error"
                    for error in reply.get("errors", ())
                )
            ):
                runs.executor_lost(record.session_id, reply.get("run_id"))
            if record.state == "pending_mount" and observed.state in {
                "ready",
                "failed",
            }:
                self.trace.record(
                    record.session_id,
                    "session_mount",
                    outcome="success" if observed.state == "ready" else "failed",
                )
            return observed
        if record.manager_handle is not None:
            return self._change(record, state="failed", mount_error="mount_lost")
        return record

    async def open(self, request: web.Request) -> web.Response:
        owner = _proof(request)
        data = await _body(request)
        session_id = data.get("session_id")
        if not isinstance(session_id, str) or not SESSION_ID.fullmatch(session_id):
            raise SessionError(400, "invalid_session_id")
        async with self._lock(session_id):
            previous = self._load(session_id)
            if previous is not None:
                self._check_owner(previous, owner)
            try:
                validate_mounted("session_open", data)
            except ContractError as error:
                raise SessionError(400, "invalid_request") from error
            profile, mode = data["profile"], data["mode"]
            # Версия транспорта не меняет идентичность ранее принятой сессии.
            fingerprint = _digest(
                {"session_id": session_id, "profile": profile, "mode": mode}
            )
            if previous is not None:
                if previous.fingerprint != fingerprint:
                    raise SessionError(409, "session_conflict")
                if self._preparation_expired(previous):
                    raise SessionError(409, "session_inactive")
                if previous.state == "pending_mount" and not previous.admitted:
                    previous = await self._admit(previous)
                return web.json_response((await self._reconcile(previous)).public())
            snapshot = await self._preflight(profile)
            record = self._accept(
                MountedSession(
                    session_id,
                    profile,
                    mode,
                    owner,
                    fingerprint,
                    secrets.token_hex(16),
                    snapshot,
                    prepare_deadline=time.time() + SESSION_PREPARE_TIMEOUT,
                )
            )
            return web.json_response((await self._admit(record)).public(), status=201)

    async def _admit(self, record: MountedSession) -> MountedSession:
        previously_requested = record.admission_requested
        with self._trace(
            record, "session_open", defer_start=not previously_requested
        ) as finish:
            record = self._change(record, admission_requested=True)
            try:
                reply = await self._remote(
                    self.manager,
                    "manager",
                    "POST",
                    "/v1/environments/admit",
                    self._provision_body(record),
                )
            except SessionError as error:
                if not previously_requested and error.status in {409, 507}:
                    self._record(record.session_id).unlink()
                    self.watched.discard(record.session_id)
                    sync_directory(self.root)
                    (self.disk.root / (self._reservation(record) + ".reserve")).unlink(
                        missing_ok=True
                    )
                    self.trace.release(record.session_id)
                    finish(None)
                raise
            try:
                validate_mounted("manager_admission_status", reply)
            except ContractError as error:
                raise SessionError(502, "manager_invalid_reply") from error
            if reply["status"] != "reserved":
                raise SessionError(502, "manager_invalid_reply")
            return self._change(record, admitted=True)

    async def status(self, request: web.Request) -> web.Response:
        async with self.locked(request) as record:
            return web.json_response((await self._reconcile(record)).public())

    def _require_tunnel_available(self, record: MountedSession) -> None:
        if (
            record.state not in {"pending_mount", "ready"}
            or not record.admitted
            or self._preparation_expired(record)
        ):
            raise SessionError(409, "session_inactive")

    async def tunnel(self, request: web.Request) -> web.Response:
        async with self.locked(request) as record:
            self._require_tunnel_available(record)
        body = await _body(request)
        async with self.locked(request) as record:
            self._require_tunnel_available(record)
            try:
                validate_mounted("session_tunnel", body)
            except ContractError as error:
                raise SessionError(400, "invalid_request") from error
            try:
                host_key = _ed25519(body["export_host_public_key"])
            except ValueError as error:
                raise SessionError(400, "invalid_ssh_key") from error
            fingerprint = _digest(host_key)
            if (
                record.tunnel_fingerprint is not None
                and record.tunnel_fingerprint != fingerprint
            ):
                raise SessionError(409, "tunnel_conflict")
            with self._trace(record, "session_tunnel"):
                record = self._change(record, tunnel_fingerprint=fingerprint)
                reply = await self._remote(
                    self.broker,
                    "broker",
                    "PUT",
                    f"/v1/slots/{record.workspace_ref}",
                    {"export_host_public_key": host_key, "mode": record.mode},
                )
                try:
                    export_client_key = _ed25519(reply.get("export_client_key"))
                except ValueError as error:
                    raise SessionError(502, "broker_invalid_reply") from error
            return web.json_response(
                {
                    "version": VERSION,
                    "ssh_port": self.ssh_port,
                    "export_client_key": export_client_key,
                }
            )

    def _provision_body(self, record: MountedSession) -> dict[str, str]:
        return {
            "version": VERSION,
            "project_id": self.project_id,
            "session_id": record.session_id,
            "workspace_ref": record.workspace_ref,
            "mode": record.mode,
        }

    async def mount(self, request: web.Request) -> web.Response:
        self.owned(request)
        body = await _body(request)
        validate_mounted("control_request", body)
        async with self.locked(request) as record:
            if self._preparation_expired(record):
                raise SessionError(409, "session_inactive")
            record = await self._reconcile(record)
            if record.state == "ready":
                return web.json_response(record.public())
            if record.state != "pending_mount":
                raise SessionError(409, "session_inactive")
            with self._trace(record, "session_mount") as finish:
                if record.tunnel_fingerprint is None:
                    raise SessionError(409, "tunnel_not_ready")
                try:
                    # Драйвер получает SFTP только после готовности туннеля.
                    async with asyncio.timeout(WORKSPACE_READY_TIMEOUT):
                        while not await self._tunnel_ready(record):
                            await asyncio.sleep(WORKSPACE_READY_INTERVAL)
                except TimeoutError:
                    raise SessionError(409, "tunnel_not_ready") from None
                record = self._change(record, mount_requested=True)
                reply = await self._remote(
                    self.manager,
                    "manager",
                    "POST",
                    "/v1/environments",
                    self._provision_body(record),
                    timeout=80,
                )
                record = self._observe(record, reply)
                if record.state != "ready":
                    finish("failed" if record.state == "failed" else "unknown")
            return web.json_response(record.public())

    async def _release_environment(self, record: MountedSession) -> bool:
        environment = await self._lookup(record)
        if environment is None:
            if record.manager_handle is not None:
                return False
            # Manager под своим lock запрещает запоздалый provision.
            released = await self._remote(
                self.manager,
                "manager",
                "DELETE",
                f"/v1/environments/by-session/{record.session_id}",
                self._provision_body(record),
                timeout=80,
            )
        else:
            handle = self._validate_environment(record, environment)
            if (
                environment.get("state") in ("released", "failed")
                and environment.get("cleanup_status") == "success"
            ):
                return True
            released = await self._remote(
                self.manager,
                "manager",
                "POST",
                f"/v1/environments/{handle}/release",
                {
                    "version": VERSION,
                    "project_id": self.project_id,
                    "session_id": record.session_id,
                    "handle": handle,
                },
                timeout=80,
            )
        self._validate_environment(record, released)
        return (
            released.get("state") in {"released", "failed"}
            and released.get("cleanup_status") == "success"
        )

    async def close(self, request: web.Request, *, runs: MountedRuns) -> web.Response:
        async with self.locked(request) as record:
            record = await self._close(record, runs)
            return web.json_response(
                record.public(),
                status=502 if record.cleanup_status == "failed" else 200,
            )

    async def _close(self, record: MountedSession, runs: MountedRuns) -> MountedSession:
        if record.state == "closed":
            self.trace.recover_closed(
                record.session_id,
                closed_at=self._record(record.session_id).stat().st_mtime,
            )
            return record
        with self._trace(record, "session_close") as finish:
            if record.cleanup_status != "failed":
                record = self._change(record, state="closing")
            stopped = False
            released = False
            disposed = False
            admission_returned = not record.admission_requested
            outcome = "failed"
            try:
                async with asyncio.timeout(SESSION_CLOSE_TIMEOUT):
                    stopped = await runs.stop_session(record.session_id)
                    released, disposed = await asyncio.gather(
                        self._release_resources(record),
                        self._dispose_context(record.session_id, runs),
                    )
                    if stopped and released and disposed and record.admission_requested:
                        admission_returned = await self._return_admission(record)
            except TimeoutError:
                outcome = "timeout"
            if not (stopped and released and disposed and admission_returned):
                finish(outcome)
                return self._change(
                    record,
                    state="failed",
                    cleanup_status="failed",
                    cleanup_error="cleanup_unconfirmed",
                )
            record = self._change(
                record, state="closed", cleanup_status="success", cleanup_error=None
            )
            (self.disk.root / (self._reservation(record) + ".reserve")).unlink(
                missing_ok=True
            )
        return record

    async def _release_resources(self, record: MountedSession) -> bool:
        try:
            if (
                record.mount_requested or record.admission_requested
            ) and not await self._release_environment(record):
                return False
            if record.tunnel_fingerprint is not None:
                await self._remote(
                    self.broker,
                    "broker",
                    "DELETE",
                    f"/v1/slots/{record.workspace_ref}",
                )
        except SessionError:
            return False
        return True

    async def _return_admission(self, record: MountedSession) -> bool:
        try:
            reply = await self._remote(
                self.manager,
                "manager",
                "DELETE",
                "/v1/environments/admit",
                self._provision_body(record),
            )
            validate_mounted("manager_admission_status", reply)
        except (SessionError, ContractError):
            return False
        return reply["status"] == "released"

    @staticmethod
    async def _dispose_context(session_id: str, runs: MountedRuns) -> bool:
        try:
            return await runs.dispose_context(session_id)
        except (RemoteError, ClientError, TimeoutError, OSError, ValueError):
            return False

    def start_watch(self, runs: MountedRuns) -> None:
        self.monitor = asyncio.create_task(self._watch(runs))

    async def stop_watch(self) -> None:
        if self.monitor is not None:
            self.monitor.cancel()
            await asyncio.gather(self.monitor, return_exceptions=True)
            self.monitor = None
        checks = tuple(self.checks.values())
        for task in checks:
            task.cancel()
        await asyncio.gather(*checks, return_exceptions=True)

    async def _watch(self, runs: MountedRuns) -> None:
        recovering = {path.stem for path in self.root.glob("*.json")}
        while True:
            for session_id in self.watched | runs.unsafe_sessions.keys() | recovering:
                if session_id not in self.checks:
                    self.checks[session_id] = asyncio.create_task(
                        self._check_session(session_id, runs, session_id in recovering)
                    )
            recovering.clear()
            await asyncio.sleep(1)

    async def _check_session(
        self, session_id: str, runs: MountedRuns, recovering: bool
    ) -> None:
        try:
            async with self._lock(session_id):
                record = self._load(session_id)
                if record is None or record.state == "closed":
                    self.watched.discard(session_id)
                    runs.unsafe_sessions.pop(session_id, None)
                    if record is not None:
                        (
                            self.disk.root / (self._reservation(record) + ".reserve")
                        ).unlink(missing_ok=True)
                        await self._close(record, runs)
                    return
                if record.state == "closing" or session_id in runs.unsafe_sessions:
                    if runs.unsafe_sessions.get(session_id) == "mount_lost":
                        record = self._change(record, mount_error="mount_lost")
                    await self._close(record, runs)
                    runs.unsafe_sessions.pop(session_id, None)
                    return
                if record.state == "failed":
                    if recovering or record.cleanup_status != "failed":
                        if record.mount_error == "mount_lost":
                            runs.workspace_lost(session_id)
                        await self._close(record, runs)
                    else:
                        self.watched.discard(session_id)
                    return
                if record.state == "pending_mount":
                    self.watched.add(session_id)
                    if self._preparation_expired(record):
                        record = self._change(record, mount_error="mount_timeout")
                        await self._close(record, runs)
                        return
                if record.state == "ready":
                    self.watched.add(session_id)
                    record = await self._reconcile(record, runs)
                    if record.state == "ready" and not await self._tunnel_ready(record):
                        record = self._change(
                            record, state="failed", mount_error="mount_lost"
                        )
                    if record.state == "failed":
                        runs.workspace_lost(session_id)
                        await self._close(record, runs)
                elif record.mount_requested:
                    # A reply lost during provision can still identify a live mount.
                    record = await self._reconcile(record)
                    if record.state == "failed" or (
                        recovering and record.state != "ready"
                    ):
                        await self._close(record, runs)
        except SessionError:
            # Transient unreachability is distinct from a confirmed mount loss.
            pass
        except (OSError, StorageBudgetExceeded):
            LOGGER.error("Не удалось сохранить исход смонтированной сессии")
        finally:
            self.checks.pop(session_id, None)

    async def _tunnel_ready(self, record: MountedSession) -> bool:
        slot = await self._remote(
            self.broker, "broker", "GET", f"/v1/slots/{record.workspace_ref}"
        )
        return slot.get("ready") is True

    @staticmethod
    def _preparation_expired(record: MountedSession) -> bool:
        return (
            record.state == "pending_mount" and time.time() >= record.prepare_deadline
        )

    def routes(self, runs: MountedRuns) -> list[web.RouteDef]:
        session = "/v1/sessions/{session_id}"
        return [
            web.post("/v1/sessions", self.open),
            web.get(session, self.status),
            web.post(session + "/tunnel", self.tunnel),
            web.post(session + "/mount", self.mount),
            web.delete(session, partial(self.close, runs=runs)),
        ]

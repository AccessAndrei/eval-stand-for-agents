"""Общий клиент v1 для GUI, headless-режима и автоматизированных запусков."""

from __future__ import annotations

import asyncio
import json
import math
import re
import secrets
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aiohttp
import asyncssh

from contracts import ContractError
from contracts.mounted import VERSION, validate_mounted

from .export import WorkspaceExport, WriteReservation

_IDENTIFIER = re.compile(r"[0-9a-f]{32}")
_MAX_RESPONSE_BYTES = 4_000_000
_MAX_EVENT_BYTES = 1_048_576
DEFAULT_RUN_TIMEOUT_S = 180
PARTIAL_WRITE_WARNING = "Обнаружена неполная запись в локальной рабочей папке."
_ERROR_CODES = frozenset(
    {
        "auth_error",
        "budget_exceeded",
        "busy",
        "cleanup_failed",
        "cleanup_unconfirmed",
        "conflict",
        "empty_prompt",
        "history_unavailable",
        "invalid_cursor",
        "invalid_request",
        "invalid_session_id",
        "invalid_ssh_key",
        "mount_failed",
        "mount_lost",
        "not_found",
        "profile_incompatible",
        "profile_incomplete",
        "previous_run_unconfirmed",
        "request_body_timeout",
        "request_too_large",
        "run_active",
        "run_conflict",
        "session_not_ready",
        "session_conflict",
        "session_inactive",
        "session_not_found",
        "storage_budget_exceeded",
        "tunnel_conflict",
        "tunnel_not_ready",
        "unauthorized",
        "unexpected_request_body",
        "workspace_not_ready",
    }
)


class ClientError(RuntimeError):
    """Диагностика содержит только известный код и стадию."""

    def __init__(
        self,
        stage: str,
        code: str,
        http_status: int | None = None,
        *,
        earliest_seq: int | None = None,
        run_status: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(f"{stage}: {code}")
        self.stage = stage
        self.code = code
        self.http_status = http_status
        self.earliest_seq = earliest_seq
        self.run_status = run_status


@dataclass(frozen=True)
class CloseReport:
    server: dict[str, Any] | None
    server_error: ClientError | None
    tunnel_closed: bool
    export_drained: bool
    partial_write: bool = False

    @property
    def ok(self) -> bool:
        return (
            self.server_error is None
            and (self.server is None or self.server.get("cleanup_status") == "success")
            and self.tunnel_closed
            and self.export_drained
        )


def collection_warning(result: dict[str, Any], mode: str) -> str:
    parts = []
    if result.get("collection_status") == "incomplete":
        parts.append("Сбор результатов не подтверждён.")
        if mode == "rw":
            parts.append("Изменения в рабочей папке могли сохраниться частично.")
    if result.get("writers_stopped") is False:
        parts.append("Остановка процессов записи не подтверждена.")
    return " ".join(parts)


def _time_limit(value: float) -> float:
    if not math.isfinite(value) or value <= 0:
        raise ValueError("Таймаут должен быть конечным положительным числом")
    return value


def _object(raw: bytes, stage: str, code: str) -> dict[str, Any]:
    try:
        parsed = json.loads(raw)
    except (ValueError, RecursionError):
        raise ClientError(stage, code) from None
    if not isinstance(parsed, dict):
        raise ClientError(stage, code)
    return parsed


async def _read(response: aiohttp.ClientResponse, stage: str) -> bytes:
    payload = bytearray()
    async for chunk in response.content.iter_chunked(65_536):
        if len(payload) + len(chunk) > _MAX_RESPONSE_BYTES:
            raise ClientError(stage, "response_too_large")
        payload.extend(chunk)
    return bytes(payload)


async def _require_success(response: aiohttp.ClientResponse, stage: str) -> None:
    status = response.status
    if 200 <= status < 300:
        return
    if 300 <= status < 400:
        raise ClientError(stage, "redirect_rejected", status)
    code = {404: "not_found", 409: "conflict", 507: "storage_budget_exceeded"}.get(
        status, "gateway_rejected"
    )
    try:
        payload = _object(await _read(response, stage), stage, "invalid_response")
        validate_mounted("gateway_error", payload)
        candidate = payload["error"]
        if candidate == "history_unavailable":
            validate_mounted("history_unavailable", payload)
    except (ClientError, ContractError):
        raise ClientError(stage, "invalid_response", status) from None
    if status in (401, 403):
        raise ClientError("authorization", "unauthorized", status)
    if candidate == "history_unavailable":
        raise ClientError(
            stage,
            candidate,
            status,
            earliest_seq=payload["earliest_seq"],
            run_status=payload["run_status"],
        )
    raise ClientError(stage, candidate if candidate in _ERROR_CODES else code, status)


class MountedClient:
    def __init__(
        self,
        gateway_url: str,
        token: str,
        *,
        timeout: float = 90.0,
        ssh_host: str | None = None,
    ) -> None:
        url = urlsplit(gateway_url)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
            or url.path not in {"", "/"}
            or any(character.isspace() for character in gateway_url)
        ):
            raise ValueError("Нужен адрес Gateway без credentials и пути")
        if url.port is not None and not 1 <= url.port <= 65_535:
            raise ValueError("Недопустимый порт Gateway")
        if (
            len(token) < 24
            or not token.isascii()
            or not token.isprintable()
            or any(c.isspace() for c in token)
        ):
            raise ValueError("CLIENT_TOKEN отсутствует либо недопустим")
        if ssh_host is not None and (
            not ssh_host or any(c.isspace() or c in "/@?#" for c in ssh_host)
        ):
            raise ValueError("Недопустимый адрес SSH-брокера")
        self.gateway_url = gateway_url.rstrip("/")
        self.ssh_host = ssh_host if ssh_host is not None else url.hostname
        self.timeout = _time_limit(timeout)
        self._token = token
        self._http: aiohttp.ClientSession | None = None
        self._sessions: set[MountedSession] = set()

    async def __aenter__(self) -> MountedClient:
        if self._http is not None:
            raise RuntimeError("Клиент уже открыт")
        self._http = aiohttp.ClientSession(
            base_url=self.gateway_url,
            headers={"Authorization": f"Bearer {self._token}"},
            timeout=self._deadline(),
            trust_env=False,
            cookie_jar=aiohttp.DummyCookieJar(),
            read_bufsize=_MAX_EVENT_BYTES // 2,
        )
        return self

    async def __aexit__(self, exc_type: object, *_: object) -> None:
        assert self._http is not None
        try:
            reports = [await session.close() for session in tuple(self._sessions)]
            if exc_type is None and any(not report.ok for report in reports):
                raise ClientError("cleanup", "cleanup_unconfirmed")
        finally:
            await self._http.close()
            self._http = None

    def session(
        self,
        root: Path,
        *,
        profile: str,
        mode: str = "rw",
        write_limit: int = 64_000_000,
        protected_paths: Iterable[str] = (),
        entry_limit: int = 256,
        spend_write: WriteReservation | None = None,
    ) -> MountedSession:
        """Создать локальные идентификаторы до первого запроса."""
        self._connection()
        if not profile or not profile.strip():
            raise ValueError("Нужно указать профиль модели")
        if mode not in {"ro", "rw"}:
            raise ValueError("Режим должен быть ro или rw")
        exporter = WorkspaceExport(
            root,
            mode=mode,
            write_limit=write_limit,
            protected_paths=protected_paths,
            entry_limit=entry_limit,
            spend_write=spend_write,
        )
        session = MountedSession(self, profile, mode, exporter)
        self._sessions.add(session)
        return session

    async def open_session(
        self,
        root: Path,
        *,
        profile: str,
        mode: str = "rw",
        write_limit: int = 64_000_000,
        protected_paths: Iterable[str] = (),
        entry_limit: int = 256,
    ) -> MountedSession:
        session = self.session(
            root,
            profile=profile,
            mode=mode,
            write_limit=write_limit,
            protected_paths=protected_paths,
            entry_limit=entry_limit,
        )
        try:
            await session.mount()
        except (ClientError, asyncio.CancelledError) as error:
            report = await session.close()
            if not report.ok:
                error.add_note("Очистка после ошибки открытия не подтверждена")
            raise
        return session

    def _connection(self) -> aiohttp.ClientSession:
        if self._http is None:
            raise RuntimeError("Откройте MountedClient через async with")
        return self._http

    def _deadline(self, timeout: float | None = None) -> aiohttp.ClientTimeout:
        return aiohttp.ClientTimeout(
            total=self.timeout if timeout is None else _time_limit(timeout),
            ceil_threshold=math.inf,
        )


class MountedSession:
    def __init__(
        self,
        client: MountedClient,
        profile: str,
        mode: str,
        exporter: WorkspaceExport,
    ) -> None:
        self.session_id = secrets.token_hex(16)
        self.profile = profile
        self.mode = mode
        self._headers = {"X-Session-Proof": secrets.token_hex(32)}
        self._client = client
        self._exporter = exporter
        self._path = f"/v1/sessions/{self.session_id}"
        self._ssh: asyncssh.SSHServerConnection | None = None
        self._opening_sent = False
        self._ready = False
        self._closed = False
        self._lock = asyncio.Lock()
        self._close_report: CloseReport | None = None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        stage: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            async with self._client._connection().request(
                method,
                path,
                json=None if payload is None else {**payload, "version": VERSION},
                headers=self._headers,
                allow_redirects=False,
            ) as response:
                cleanup_failed = method == "DELETE" and response.status == 502
                if not cleanup_failed:
                    await _require_success(response, stage)
                snapshot = _object(
                    await _read(response, stage), stage, "invalid_response"
                )
                if cleanup_failed and snapshot.get("cleanup_status") != "failed":
                    raise ClientError(stage, "cleanup_unconfirmed", 502)
                return snapshot
        except (aiohttp.ClientError, TimeoutError, OSError):
            raise ClientError(stage, "gateway_transport_error") from None

    def _session_state(self, value: dict[str, Any], stage: str) -> str:
        try:
            validate_mounted("session_status", value)
        except ContractError:
            raise ClientError(stage, "invalid_session_response") from None
        if value["session_id"] != self.session_id:
            raise ClientError(stage, "invalid_session_response")
        return value["state"]

    async def mount(self) -> dict[str, Any]:
        """Открыть сессию и подтвердить mount до запуска сообщения."""
        async with self._lock:
            if self._closed:
                raise ClientError("prepare", "session_closed")
            if self._ready:
                return await self.status()
            try:
                async with asyncio.timeout(self._client.timeout):
                    previous_open = self._opening_sent
                    self._opening_sent = True
                    try:
                        opened = await self._request(
                            "POST",
                            "/v1/sessions",
                            stage="prepare",
                            payload={
                                "session_id": self.session_id,
                                "profile": self.profile,
                                "mode": self.mode,
                            },
                        )
                    except ClientError as error:
                        if error.http_status in (400, 401, 403, 404, 409, 507):
                            self._opening_sent = previous_open
                        raise
                    if self._session_state(opened, "prepare") in {"closed", "failed"}:
                        raise ClientError("prepare", "session_unavailable")
                    if self._ssh is None:
                        await self._open_tunnel()
                    mounted = await self._request(
                        "POST", f"{self._path}/mount", stage="prepare", payload={}
                    )
                    state = self._session_state(mounted, "prepare")
                    while state == "pending_mount":
                        await asyncio.sleep(0.1)
                        mounted = await self.status()
                        state = mounted["state"]
                    if state != "ready":
                        raise ClientError("prepare", "mount_failed")
                    self._ready = True
                    return mounted
            except TimeoutError:
                raise ClientError("prepare", "mount_timeout") from None

    async def _open_tunnel(self) -> None:
        host_key = self._exporter.host_public_key
        registration = await self._request(
            "POST",
            f"{self._path}/tunnel",
            stage="prepare",
            payload={"export_host_public_key": host_key},
        )
        try:
            validate_mounted("session_tunnel_status", registration)
        except ContractError:
            raise ClientError("prepare", "invalid_tunnel_registration") from None
        port = registration["ssh_port"]
        if type(port) is not int:
            raise ClientError("prepare", "invalid_tunnel_registration")
        export_key = self._ssh_public_key(registration.get("export_client_key"))
        try:
            self._ssh = await self._exporter.connect(
                self._client.ssh_host, port, export_key, timeout=self._client.timeout
            )
        except (asyncssh.Error, OSError):
            raise ClientError("prepare", "ssh_tunnel_failed") from None
        except (RuntimeError, ValueError):
            raise ClientError("prepare", "export_failed") from None

    @staticmethod
    def _ssh_public_key(value: object) -> asyncssh.SSHKey:
        if (
            not isinstance(value, str)
            or len(value) > 1024
            or not value.isascii()
            or len(value.splitlines()) != 1
            or not value.startswith("ssh-ed25519 ")
        ):
            raise ClientError("prepare", "invalid_ssh_public_key")
        try:
            key = asyncssh.import_public_key(value)
        except asyncssh.KeyImportError:
            raise ClientError("prepare", "invalid_ssh_public_key") from None
        if key.get_algorithm() != "ssh-ed25519":
            raise ClientError("prepare", "invalid_ssh_public_key")
        return key

    async def status(self) -> dict[str, Any]:
        snapshot = await self._request("GET", self._path, stage="session")
        self._session_state(snapshot, "session")
        return snapshot

    def _run_path(self, run_id: str) -> str:
        if not _IDENTIFIER.fullmatch(run_id):
            raise ValueError("run_id должен содержать 32 строчных hex-символа")
        return f"{self._path}/runs/{run_id}"

    def _check_run(self, response: dict[str, Any], run_id: str, stage: str) -> None:
        if (
            response.get("session_id") != self.session_id
            or response.get("run_id") != run_id
        ):
            raise ClientError(stage, "invalid_run_response")

    def _check_run_status(
        self, response: dict[str, Any], run_id: str, stage: str
    ) -> None:
        try:
            validate_mounted("run_status", response)
        except ContractError:
            raise ClientError(stage, "invalid_run_response") from None
        self._check_run(response, run_id, stage)
        if (result := response.get("result")) is not None:
            self._check_run(result, run_id, stage)

    async def start_run(
        self,
        prompt: str,
        *,
        timeout_s: int,
        task_id: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Принять один turn. Для явного повтора передайте исходный run_id."""
        if not self._ready or self._closed:
            raise ClientError("execution", "session_not_ready")
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("Сообщение пустое")
        if type(timeout_s) is not int or timeout_s <= 0:
            raise ValueError("Таймаут запуска должен быть положительным целым")
        run_id = secrets.token_hex(16) if run_id is None else run_id
        self._run_path(run_id)
        body = {"run_id": run_id, "prompt": prompt, "timeout_s": timeout_s}
        if task_id is not None:
            body["task_id"] = task_id
        result = await self._request(
            "POST", f"{self._path}/runs", stage="execution", payload=body
        )
        self._check_run_status(result, run_id, "execution")
        return result

    async def run_status(self, run_id: str) -> dict[str, Any]:
        response = await self._request("GET", self._run_path(run_id), stage="execution")
        self._check_run_status(response, run_id, "execution")
        return response

    async def cancel_run(self, run_id: str) -> dict[str, Any]:
        response = await self._request(
            "POST", f"{self._run_path(run_id)}/cancel", stage="execution", payload={}
        )
        self._check_run_status(response, run_id, "execution")
        return response

    async def events(
        self, run_id: str, *, after: int = 0, timeout: float | None = None
    ) -> AsyncIterator[dict[str, Any]]:
        """Открыть поток исходного запуска с последнего полученного seq."""
        if type(after) is not int or after < 0:
            raise ValueError("Курсор событий должен быть неотрицательным целым")
        path = f"{self._run_path(run_id)}/events"
        last = after
        terminal = False
        clock = asyncio.get_running_loop().time
        deadline = clock() + (
            self._client.timeout if timeout is None else _time_limit(timeout)
        )
        while (remaining := deadline - clock()) > 0:
            try:
                async with self._client._connection().get(
                    path,
                    params={"after": str(last)},
                    headers=self._headers,
                    timeout=self._client._deadline(remaining),
                    allow_redirects=False,
                ) as response:
                    await _require_success(response, "events")
                    async for line in response.content:
                        if terminal or len(line) > _MAX_EVENT_BYTES:
                            raise ClientError("events", "invalid_event")
                        if not line.endswith(b"\n"):
                            break
                        event = _object(line, "events", "invalid_event")
                        try:
                            validate_mounted("event", event)
                        except ContractError:
                            raise ClientError("events", "invalid_event") from None
                        if event["seq"] != last + 1:
                            raise ClientError("events", "invalid_event")
                        if event["type"] == "result":
                            self._check_run(event["result"], run_id, "events")
                            terminal = True
                        last = event["seq"]
                        yield event
            except ClientError as error:
                if error.run_status is not None:
                    self._check_run_status(error.run_status, run_id, "events")
                raise
            except (aiohttp.ClientError, TimeoutError, OSError):
                pass
            except ValueError:
                raise ClientError("events", "invalid_event") from None
            if terminal:
                return
            await asyncio.sleep(min(0.2, max(0, deadline - clock())))
        raise ClientError("events", "stream_interrupted")

    async def close(self) -> CloseReport:
        """Остановить серверную среду до отзыва доступа к локальной папке."""
        async with self._lock:
            self._closed = True
            previous = self._close_report
            server = previous.server if previous else None
            server_error = None
            try:
                if self._opening_sent and (
                    server is None or server.get("cleanup_status") != "success"
                ):
                    server = await self._request("DELETE", self._path, stage="cleanup")
                    state = self._session_state(server, "cleanup")
                    if server.get("cleanup_status") != "success":
                        server_error = ClientError("cleanup", "cleanup_unconfirmed")
                    elif state != "closed":
                        server = None
                        server_error = ClientError(
                            "cleanup", "invalid_session_response"
                        )
            except ClientError as error:
                server = None
                server_error = error
            finally:
                tunnel_closed = await self._close_tunnel()
                export_drained = await self._drain_export()
                self._client._sessions.discard(self)
                self._close_report = CloseReport(
                    server,
                    server_error,
                    tunnel_closed,
                    export_drained,
                    partial_write=self._exporter.partial_write,
                )
            return self._close_report

    async def _close_tunnel(self) -> bool:
        if self._ssh is None:
            return True
        try:
            self._ssh.close()
            async with asyncio.timeout(self._client.timeout):
                await self._ssh.wait_closed()
        except (asyncssh.Error, OSError, RuntimeError, TimeoutError):
            return False
        self._ssh = None
        return True

    async def _drain_export(self) -> bool:
        try:
            async with asyncio.timeout(self._client.timeout):
                return await self._exporter.close(timeout=self._client.timeout)
        except (asyncssh.Error, OSError, RuntimeError, TimeoutError):
            return False

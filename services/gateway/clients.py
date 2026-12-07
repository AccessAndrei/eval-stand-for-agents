"""Внутренние операции имеют сроки; командные POST не повторяются."""

import json

import aiohttp


class RemoteError(RuntimeError):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


class Client:
    def __init__(
        self,
        url: str,
        token: str,
        project_id: str,
        *,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self.session = session
        self.url = url.rstrip("/")
        self.headers = {"Authorization": "Bearer " + token, "X-Project-ID": project_id}

    async def request(
        self, method: str, path: str, body: dict | None = None, timeout: float = 30
    ) -> dict:
        session = self.session
        if session is None:
            raise RuntimeError("Gateway HTTP transport is not started")
        async with session.request(
            method,
            self.url + path,
            json=body,
            headers=self.headers,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=timeout),
        ) as response:
            if 300 <= response.status < 400:
                raise RemoteError(response.status, "redirect_rejected")
            raw = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                raw.extend(chunk)
                if len(raw) > 3_000_000:
                    raise RemoteError(502, "response_too_large")
            if response.status >= 400:
                # Не включать произвольное тело upstream в ошибку/журнал.
                code = "remote_error"
                try:
                    value = json.loads(raw)
                    candidate = value.get("error")
                    if isinstance(candidate, str) and candidate in {
                        "budget_exceeded",
                        "storage_budget_exceeded",
                        "busy",
                        "auth_error",
                        "workspace_mount_lost",
                        "cleanup_failed",
                        "foreign_resource",
                        "invalid_workspace_request",
                        "unknown_workspace",
                        "unknown_workspace_run",
                        "workspace_run_conflict",
                        "execution_cannot_replay",
                        "foreign_project",
                        "foreign_handle",
                        "docker_unavailable",
                        "proxy_ref_fenced",
                    }:
                        code = candidate
                except (ValueError, AttributeError, RecursionError):
                    pass
                raise RemoteError(response.status, code)
            if response.status == 204:
                return {}
            try:
                value = json.loads(raw)
            except (ValueError, RecursionError) as error:
                raise RemoteError(502, "invalid_remote_reply") from error
            if not isinstance(value, dict):
                raise RemoteError(502, "invalid_remote_reply")
            return value

"""Авторизованный Responses-прокси без повторов и обходного маршрута."""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Awaitable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web

from contracts import ContractError
from contracts.validation import validate_provider_snapshot
from services.common.http import valid_bearer
from services.common.storage import atomic_json
from services.llm_proxy.auth import ProviderAuthError, provider_credential
from services.llm_proxy.budget import BudgetError, Ledger, RunBinding, run_path
from services.llm_proxy.profiles import (
    MOCK_BUDGET,
    Profile,
    ProfileError,
    load_profiles,
    mock_input_tokens,
)
from services.llm_proxy.stream import SSEObserver, provider_error_code

CLOSE_TIMEOUT = 10
_PROVIDER_REQUEST_ID = re.compile(r"req_[A-Za-z0-9]{1,64}")
_SIWC_UNSUPPORTED_FIELDS = {
    "conversation",
    "max_tool_calls",
    "moderation",
    "prompt",
    "temperature",
    "top_logprobs",
    "top_p",
    "truncation",
}
_SIWC_OMIT_FIELDS = _SIWC_UNSUPPORTED_FIELDS | {
    "background",
    "max_output_tokens",
    "metadata",
    "multi_agent",
    "previous_response_id",
    "prompt_cache_retention",
    "safety_identifier",
    "tools",
    "user",
}


def _siwc_request(body: dict[str, Any]) -> dict[str, Any]:
    """Перенести определения локальных инструментов в начало явной истории."""
    if any(body.get(field) is not None for field in _SIWC_UNSUPPORTED_FIELDS) or any(
        body.get(field) not in (None, False) for field in ("background", "multi_agent")
    ):
        raise ValueError("unsupported_siwc_parameter")
    tools = body.get("tools", [])
    if not isinstance(tools, list) or any(
        not isinstance(tool, dict) or tool.get("type") not in ("function", "custom")
        for tool in tools
    ):
        raise ValueError("unsupported_siwc_tool")
    history = [
        {**item, "role": "developer"}
        if isinstance(item, dict) and item.get("role") == "system"
        else item
        for item in body["input"]
    ]
    if tools:
        history.insert(
            0, {"type": "additional_tools", "role": "developer", "tools": tools}
        )
    return {
        **{key: value for key, value in body.items() if key not in _SIWC_OMIT_FIELDS},
        "store": False,
        "input": history,
    }


class Proxy:
    def __init__(
        self,
        profiles: dict[str, Profile],
        state_dir: Path,
        token: str,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        if len(token) < 24:
            raise ValueError("Требуется отдельный управляющий токен")
        self.profiles, self.state_dir, self.token = profiles, state_dir, token
        self.environ = os.environ if environ is None else environ
        self.ledgers: dict[str, Ledger] = {}
        self.bindings: dict[RunBinding, str] = {}
        self.tasks: dict[str, asyncio.Task] = {}
        self.storage_failed = False
        state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        state_dir.chmod(0o700)
        for path in state_dir.glob("*.json"):
            ledger = Ledger.load(path)
            if not ledger.data["closed"]:
                ledger.fail("interrupted")
                ledger.close()
            self._remember(path.stem, ledger)

    def _remember(self, reference: str, ledger: Ledger) -> None:
        if self.bindings.setdefault(ledger.binding, reference) != reference:
            raise ValueError("duplicate_run_binding")
        self.ledgers[reference] = ledger

    def authorize(self, request: web.Request) -> None:
        if not valid_bearer(request.headers.get("Authorization", ""), self.token):
            raise web.HTTPUnauthorized()

    def ledger(self, request: web.Request) -> Ledger:
        reference = request.match_info["proxy_ref"]
        run_path(self.state_dir, reference)
        ledger = self.ledgers.get(reference)
        if ledger is None:
            raise web.HTTPNotFound()
        return ledger

    async def verify(self, name: str) -> Profile:
        profile = self.profiles.get(name)
        if profile is None:
            raise ProfileError("unknown_profile")
        self.check_profile(profile)
        try:
            validate_provider_snapshot(profile.snapshot(), name)
        except ContractError as error:
            raise ProfileError("profile_snapshot_invalid") from error
        if profile.budget_mode == "observed_usage":
            return profile
        async with self.session.get(
            profile.endpoint.rstrip("/") + "/budget-capabilities",
            timeout=aiohttp.ClientTimeout(total=min(profile.timeout_s, 10)),
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                raise ProfileError("budget_capability_unavailable")
            raw = bytearray()
            async for chunk in response.content.iter_chunked(4096):
                raw.extend(chunk)
                if len(raw) > 65_536:
                    raise ProfileError("invalid_budget_capability")
            proof = json.loads(raw)
            if (
                proof.get("mechanism") != MOCK_BUDGET
                or proof.get("enforces_max_output_tokens") is not True
                or profile.model not in proof.get("models", [])
            ):
                raise ProfileError("token_bound_unverified")
        return profile

    def check_profile(self, profile: Profile) -> str | None:
        profile.compatible()
        return provider_credential(profile, self.environ)

    async def health(self, request: web.Request) -> web.Response:
        self.authorize(request)
        if self.storage_failed:
            raise web.HTTPServiceUnavailable(text="proxy_state_unavailable")
        return web.json_response({"status": "ready"})

    async def preflight(self, request: web.Request) -> web.Response:
        self.authorize(request)
        profile = await self.verify(request.match_info["profile"])
        return web.json_response(
            {
                "compatible": True,
                "provider_profile": profile.name,
                "provider_snapshot": profile.snapshot(),
            }
        )

    def status(self, ledger: Ledger) -> dict[str, Any]:
        snapshot = ledger.data["profile_snapshot"]
        return {
            **ledger.binding.public(),
            "provider_profile": ledger.data["profile"],
            "model": snapshot["model"],
            "provider_snapshot": snapshot,
            "observed_model": ledger.data.get("observed_model"),
            "tokens": ledger.tokens(),
            "closed": ledger.data["closed"],
            "error": ledger.data["error"],
            "requests": ledger.data["requests"],
            "upstream_failure": ledger.data.get("upstream_failure"),
        }

    def _existing_run(
        self, path: Path, profile: str, binding: RunBinding
    ) -> Ledger | None:
        if self.storage_failed:
            raise web.HTTPServiceUnavailable(text="proxy_state_unavailable")
        if path.with_suffix(".closed").exists():
            raise web.HTTPConflict(text="run_closed")
        ledger = self.ledgers.get(path.stem)
        if ledger is None and path.exists():
            self.storage_failed = True
            raise web.HTTPServiceUnavailable(text="proxy_state_unavailable")
        if ledger is not None and (
            ledger.data["profile"] != profile or ledger.binding != binding
        ):
            raise web.HTTPConflict(text="run_conflict")
        if self.bindings.get(binding, path.stem) != path.stem:
            raise web.HTTPConflict(text="run_conflict")
        return ledger

    async def open_run(self, request: web.Request) -> web.Response:
        self.authorize(request)
        body = await request.json()
        if not isinstance(body, dict) or "provider_profile" not in body:
            raise ValueError("invalid_open_request")
        name = body.pop("provider_profile")
        binding = RunBinding.read(body)
        reference = request.match_info["proxy_ref"]
        path = run_path(self.state_dir, reference)
        ledger = self._existing_run(path, name, binding)
        if ledger is None:
            profile = await self.verify(name)
            # После проверки профиля запрос мог быть закрыт или уже принят.
            ledger = self._existing_run(path, name, binding)
            if ledger is None:
                try:
                    ledger = Ledger.create(path, profile.snapshot(), binding)
                except OSError as error:
                    # После неясного исхода записи только перезапуск сверит журнал.
                    self.storage_failed = True
                    raise web.HTTPServiceUnavailable(
                        text="proxy_state_unavailable"
                    ) from error
                self._remember(reference, ledger)
        result = self.status(ledger)
        if grant := ledger.inference_token:
            result["inference_token"] = grant
        return web.json_response(result)

    async def get_run(self, request: web.Request) -> web.Response:
        self.authorize(request)
        ledger = self.ledger(request)
        return web.json_response(self.status(ledger))

    async def close_run(self, request: web.Request) -> web.Response:
        self.authorize(request)
        reference = request.match_info["proxy_ref"]
        path = run_path(self.state_dir, reference)
        if reference not in self.ledgers:
            # Даже если открытие ещё проверяет профиль, оно больше не выдаст grant.
            try:
                atomic_json(path.with_suffix(".closed"), {"version": "v1"})
            except OSError as error:
                self.storage_failed = True
                raise web.HTTPServiceUnavailable(
                    text="proxy_state_unavailable"
                ) from error
            return web.json_response({"error": "proxy_ref_fenced"}, status=404)
        ledger = self.ledger(request)
        try:
            ledger.close()
        finally:
            if task := self.tasks.get(reference):
                if not task.cancelling():
                    task.cancel()
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    await asyncio.shield(asyncio.gather(task, return_exceptions=True))
        return web.json_response(
            {
                **self.status(ledger),
                "request_trace": ledger.data.get("request_trace", []),
            }
        )

    async def responses(self, request: web.Request) -> web.StreamResponse:
        reference = request.match_info["proxy_ref"]
        ledger = self.ledgers.get(reference)
        if ledger is None:
            raise web.HTTPUnauthorized()
        if not ledger.matches_grant(request.headers.get("Authorization", "")):
            raise web.HTTPUnauthorized()
        ledger.check_open()
        if reference in self.tasks:
            raise web.HTTPConflict(text="busy")
        profile = Profile(**ledger.data["profile_snapshot"])
        try:
            credential = self.check_profile(profile)
        except ProviderAuthError:
            ledger.fail("auth_error")
            raise
        body = await request.json()
        # После ожидания тела запрос ещё не правомочен менять бюджет или итог.
        ledger.check_open()
        if reference in self.tasks:
            raise web.HTTPConflict(text="busy")
        if (
            not isinstance(body, dict)
            or body.get("model") != profile.model
            or body.get("stream") is not True
            or not isinstance(body.get("input"), list)
            or body.get("previous_response_id") is not None
        ):
            ledger.fail(
                "previous_response_id_unsupported"
                if isinstance(body, dict)
                and body.get("previous_response_id") is not None
                else "invalid_responses_request"
            )
            raise ValueError("invalid_responses_request")
        if profile.auth == "siwc":
            try:
                upstream_body = _siwc_request(body)
            except ValueError:
                ledger.fail("invalid_responses_request")
                raise
        else:
            upstream_body = {**body, "max_output_tokens": profile.output_limit}
        request_id = (
            ledger.reserve_observed()
            if profile.budget_mode == "observed_usage"
            else ledger.reserve(mock_input_tokens(upstream_body), profile.output_limit)
        )
        self.tasks[reference] = asyncio.current_task()
        try:
            return await self.forward(
                request, profile, upstream_body, ledger, request_id, credential
            )
        finally:
            if self.tasks.get(reference) is asyncio.current_task():
                self.tasks.pop(reference, None)

    async def forward(
        self,
        request: web.Request,
        profile: Profile,
        body: dict[str, Any],
        ledger: Ledger,
        request_id: str,
        credential: str | None,
    ) -> web.StreamResponse:
        observer, forwarded, ending = SSEObserver(), 0, bytearray()
        settled = False
        finished = False
        started = time.monotonic()
        started_at = datetime.now(UTC)
        request_number = ledger.data["requests"]
        request_outcome = "transport_error"
        request_tokens = None
        downstream = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        request_ids = {"client_request_id": request_id} if credential else {}

        def record_request() -> None:
            ledger.record_request_trace(
                number=request_number,
                started_at=started_at,
                duration_s=time.monotonic() - started,
                outcome=request_outcome,
                tokens=request_tokens,
            )

        async def send_downstream(operation: Awaitable[object]) -> bool:
            nonlocal request_outcome
            try:
                await operation
            except ConnectionError:
                if observer.sse_error:
                    raise
                request_outcome = "cancelled"
                ledger.fail(request_outcome)
                return False
            return True

        try:
            upstream = await self.post_model(
                profile, body, request.match_info["proxy_ref"], request_id, credential
            )
            async with upstream:
                if request_ids:
                    provider_id = upstream.headers.get("x-request-id", "")
                    if _PROVIDER_REQUEST_ID.fullmatch(provider_id):
                        request_ids["provider_request_id"] = provider_id
                if upstream.status != 200:
                    request_outcome = (
                        "auth_error"
                        if upstream.status in {401, 403}
                        else "provider_error"
                    )
                    await self.record_rejection(upstream, ledger, request_ids)
                    ledger.fail(request_outcome)
                    return web.json_response({"error": "provider_error"}, status=502)
                if not await send_downstream(downstream.prepare(request)):
                    return downstream
                async for chunk in upstream.content.iter_chunked(16_384):
                    forwarded += len(chunk)
                    if forwarded > 8_388_608:
                        raise ValueError("stream_limit_exceeded")
                    observer.feed(chunk)
                    if observer.terminal:
                        ending.extend(chunk)
                    elif not await send_downstream(downstream.write(chunk)):
                        return downstream
                if observer.terminal is None or observer.buffer.strip():
                    raise ValueError("incomplete_response_stream")
                if (
                    observer.terminal != "response.completed"
                    or observer.usage is None
                    or observer.sse_error
                ):
                    ledger.data["upstream_failure"] = {
                        **request_ids,
                        **observer.failure_details(),
                    }
                if observer.usage is not None:
                    request_tokens = ledger.settle(request_id, observer.usage)
                    settled = True
                if credential:
                    ledger.observe_model(observer.model)
                if observer.terminal != "response.completed":
                    ledger.fail("provider_error")
                elif observer.usage is None:
                    ledger.fail("upstream_usage_unconfirmed")
                if observer.terminal != "response.completed" or observer.sse_error:
                    request_outcome = "provider_error"
                elif not settled:
                    request_outcome = "unknown"
                else:
                    request_outcome = "success"
                record_request()
                finished = True
            # Codex может начать следующий запрос сразу после completed;
            # запрос upstream и резерв финализируются до отправки этого события.
            self.tasks.pop(request.match_info["proxy_ref"], None)
            await downstream.write(ending)
            await downstream.write_eof()
            return downstream
        except asyncio.CancelledError:
            if not finished:
                request_outcome = "cancelled"
                ledger.fail("cancelled")
            raise
        except (
            aiohttp.ClientError,
            asyncio.TimeoutError,
            ConnectionError,
            ValueError,
            BudgetError,
        ) as error:
            deadline_exceeded = isinstance(error, TimeoutError)
            if deadline_exceeded:
                request_outcome = "timeout"
            elif isinstance(error, BudgetError):
                request_outcome = "provider_error"
            if not finished and not settled:
                failure = {**request_ids, **observer.failure_details()}
                if failure:
                    ledger.data["upstream_failure"] = failure
                ledger.fail(
                    "upstream_generation_timeout"
                    if deadline_exceeded
                    and downstream.prepared
                    and observer.terminal is None
                    and not observer.sse_error
                    else "transport_error"
                )
            if not downstream.prepared:
                return web.json_response({"error": "transport_error"}, status=502)
            # Резерв сохранён; транспорт обрывается без повторного upstream.
            if request.transport is not None:
                request.transport.close()
            return downstream
        finally:
            if not finished:
                record_request()

    async def record_rejection(
        self,
        response: aiohttp.ClientResponse,
        ledger: Ledger,
        request_ids: Mapping[str, str],
    ) -> None:
        """Сохранять только статус и известные имена параметров, без текста ответа."""
        try:
            raw = await response.content.readexactly(65_536)
        except asyncio.IncompleteReadError as error:
            raw = error.partial
        text = raw.decode("utf-8", errors="replace").lower()
        parameters = (
            "model",
            "instructions",
            "store",
            "tools",
            "include",
            "reasoning",
            "text",
            "temperature",
            "top_p",
            "service_tier",
            "metadata",
            "max_output_tokens",
            "parallel_tool_calls",
            "prompt_cache_key",
            "safety_identifier",
            "truncation",
        )
        failure: dict[str, Any] = {
            **request_ids,
            "http_status": response.status,
            "mentioned_parameters": [key for key in parameters if key in text],
        }
        try:
            payload = json.loads(raw)
        except (ValueError, RecursionError):
            payload = None
        detail = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(detail, dict) and (
            code := provider_error_code(detail.get("code"))
        ):
            failure["reason"] = code
        ledger.data["upstream_failure"] = failure
        ledger.save()

    async def post_model(
        self,
        profile: Profile,
        body: dict[str, Any],
        run_id: str,
        request_id: str,
        credential: str | None,
    ) -> aiohttp.ClientResponse:
        headers = {"X-Eval-Run-Id": run_id}
        if credential is not None:
            headers["Authorization"] = "Bearer " + credential
            headers["X-Client-Request-Id"] = request_id
        return await self.session.post(
            profile.endpoint.rstrip("/") + "/responses",
            json=body,
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=profile.timeout_s),
            allow_redirects=False,
        )


PROXY_KEY = web.AppKey("proxy", Proxy)


@web.middleware
async def errors(request: web.Request, handler: Any) -> web.StreamResponse:
    try:
        return await handler(request)
    except ProfileError as error:
        return web.json_response({"error": str(error)}, status=422)
    except BudgetError as error:
        return web.json_response({"error": str(error)}, status=429)
    except ProviderAuthError:
        return web.json_response({"error": "auth_error"}, status=401)
    except (ValueError, KeyError, TypeError):
        return web.json_response({"error": "invalid_request"}, status=400)
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return web.json_response({"error": "provider_unavailable"}, status=503)


def create_app(
    profiles_path: Path,
    state_dir: Path,
    token: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> web.Application:
    proxy = Proxy(
        load_profiles(profiles_path, environ),
        state_dir,
        token,
        environ=environ,
    )
    app = web.Application(middlewares=[errors], client_max_size=1_048_576)
    app[PROXY_KEY] = proxy

    async def lifecycle(application: web.Application):
        async with aiohttp.ClientSession(trust_env=False) as session:
            proxy.session = session
            yield
            for task in list(proxy.tasks.values()):
                task.cancel()
            await asyncio.gather(*list(proxy.tasks.values()), return_exceptions=True)
            for ledger in proxy.ledgers.values():
                ledger.close()

    app.cleanup_ctx.append(lifecycle)
    app.router.add_get("/health", proxy.health)
    app.router.add_get("/v1/profiles/{profile}", proxy.preflight)
    app.router.add_post("/v1/runs/{proxy_ref}", proxy.open_run)
    app.router.add_get("/v1/runs/{proxy_ref}", proxy.get_run)
    app.router.add_post("/v1/runs/{proxy_ref}/close", proxy.close_run)
    app.router.add_post("/v1/runs/{proxy_ref}/responses", proxy.responses)
    return app

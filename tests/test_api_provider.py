"""Сменяемый API-провайдер: ключ только upstream, история и ошибки без секретов."""

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp import ClientPayloadError, ClientResponse, ServerDisconnectedError, web
from aiohttp.test_utils import TestClient, TestServer

from services.llm_proxy.app import Proxy, create_app
from services.llm_proxy.budget import Ledger, RunBinding
from services.llm_proxy.mock import encode_event
from services.llm_proxy.profiles import Profile, ProfileError, load_profiles
from services.llm_proxy.stream import SSEObserver

TOKEN = "management-test-token-not-secret-00000"
KEY = "test-provider-key-not-a-real-secret"
PROVIDER_REQUEST_ID = "req_" + "a" * 32
AUTH = {"Authorization": "Bearer " + TOKEN}
RUN = {
    "provider_profile": "course-provider",
    "version": "v1",
    "session_id": "a" * 32,
    "run_id": "b" * 32,
}


def profile_file(
    tmp_path: Path,
    endpoint: str,
    protocol: str = "responses",
    *,
    timeout_s: float = 5,
) -> Path:
    path = tmp_path / "profiles.json"
    path.write_text(
        json.dumps(
            {
                "course-provider": {
                    "model": "course-model-id",
                    "endpoint": endpoint,
                    "protocol": protocol,
                    "auth": "api_key",
                    "api_key_env": "COURSE_KEY",
                    "timeout_s": timeout_s,
                    "output_limit": 256,
                    "budget_mode": "observed_usage",
                    "budget_mechanism": "observed-usage-v1",
                }
            }
        )
    )
    return path


def completed() -> bytes:
    return encode_event(
        {
            "type": "response.completed",
            "response": {
                "usage": {"input_tokens": 10, "output_tokens": 2},
                "output": [],
            },
        }
    )


async def run_request(client: TestClient) -> ClientResponse:
    opened = await client.post("/v1/runs/api-run", json=RUN, headers=AUTH)
    assert opened.status == 200, await opened.text()
    token = (await opened.json())["inference_token"]
    assert token != KEY
    return await client.post(
        "/v1/runs/api-run/responses",
        headers={"Authorization": "Bearer " + token},
        json={"model": "course-model-id", "stream": True, "input": []},
    )


@pytest.mark.parametrize("key", [None, "", "white space", "line\nbreak", "не-ascii"])
def test_missing_or_invalid_api_key_rejected_before_start(
    tmp_path: Path, key: str | None
) -> None:
    async def scenario() -> None:
        path = profile_file(tmp_path, "https://provider.example/v1")
        environ = {} if key is None else {"COURSE_KEY": key}
        app = create_app(path, tmp_path / "state", TOKEN, environ=environ)
        async with TestClient(TestServer(app)) as client:
            reply = await client.post(
                "/v1/runs/api-run",
                headers=AUTH,
                json=RUN,
            )
            assert reply.status == 401
            assert await reply.json() == {"error": "auth_error"}
            assert not (tmp_path / "state" / "api-run.json").exists()

    asyncio.run(scenario())


def test_env_config_and_legacy_history_have_no_secret_dependency(
    tmp_path: Path,
) -> None:
    profiles = load_profiles(
        Path("config/profiles.json"),
        {
            "MODEL_ID": "future-model",
            "MODEL_ENDPOINT": "https://future.example/api",
            "MODEL_API_KEY": KEY,
        },
    )
    profile = profiles["api"]
    profile.compatible()
    assert profile.model == "future-model"
    assert profile.endpoint == "https://future.example/api"
    assert KEY not in json.dumps(profile.snapshot())
    assert "model_env" not in profile.snapshot()
    old = {
        **profile.snapshot(),
        "name": "luna",
        "model": "gpt-6-luna",
        "auth": "chatgpt",
        "api_key_env": None,
    }
    historical = Profile(**old)
    assert historical.snapshot()["model"] == "gpt-6-luna"
    with pytest.raises(ProfileError):
        historical.compatible()


def test_api_key_requires_https_except_loopback(tmp_path: Path) -> None:
    for endpoint in ("http://provider.example/v1", "https://provider.example/\npath"):
        profile = load_profiles(profile_file(tmp_path, endpoint))["course-provider"]
        with pytest.raises(ProfileError):
            profile.compatible()
    for endpoint in (
        "https://provider.example/v1",
        "http://127.0.0.1:8090",
        "http://[::1]:8090",
    ):
        load_profiles(profile_file(tmp_path, endpoint))["course-provider"].compatible()


@pytest.mark.parametrize("missing", [None, "OPENAI_API_KEY", "OPENROUTER_API_KEY"])
def test_campaign_profiles_select_separate_credentials_in_one_proxy(
    tmp_path: Path, missing: str | None
) -> None:
    async def scenario() -> None:
        providers = {
            "terra": ("gpt-6.1-terra", "https://api.openai.com/v1", "OPENAI_API_KEY"),
            "luna": ("gpt-6-luna", "https://api.openai.com/v1", "OPENAI_API_KEY"),
            "deepseek": (
                "deepseek/deepseek-v4.1-flash-1017",
                "https://openrouter.ai/api/v1",
                "OPENROUTER_API_KEY",
            ),
        }
        token_path = tmp_path / "siwc-token"
        token_path.write_text(KEY)
        environ = {
            "SIWC_TOKEN_FILE": str(token_path),
            "MODEL_API_KEY": KEY,
            "MODEL_ID": "generic-model",
            "MODEL_ENDPOINT": "https://generic.example/v1",
            "OPENAI_API_KEY": "provider-fixture-openai-key",
            "OPENROUTER_API_KEY": "provider-fixture-openrouter-key",
        }
        if missing is not None:
            del environ[missing]
        state = tmp_path / "state"
        app = create_app(
            Path("config/profiles.json"),
            state,
            TOKEN,
            environ=environ,
        )
        async with TestClient(TestServer(app)) as client:
            for name, (model, endpoint, key_env) in providers.items():
                reply = await client.get(f"/v1/profiles/{name}", headers=AUTH)
                if key_env == missing:
                    assert reply.status == 401
                    assert await reply.json() == {"error": "auth_error"}
                    continue
                assert reply.status == 200
                snapshot = (await reply.json())["provider_snapshot"]
                assert snapshot["model"] == model
                assert snapshot["endpoint"] == endpoint
                assert snapshot["protocol"] == "responses"
                assert snapshot["auth"] == "api_key"
                assert snapshot["api_key_env"] == key_env
                assert snapshot["timeout_s"] == 600
                assert snapshot["output_limit"] == 30_000
                assert snapshot["token_limit"] == 100_000
                assert snapshot["budget_mode"] == "observed_usage"
                for key in ("MODEL_API_KEY", "OPENAI_API_KEY", "OPENROUTER_API_KEY"):
                    if key in environ:
                        assert environ[key] not in json.dumps(snapshot)
            assert not list(state.iterdir())

    asyncio.run(scenario())


def test_bearer_forwarded_once_usage_saved_without_secret(tmp_path: Path) -> None:
    async def scenario() -> None:
        calls = []

        async def upstream(request: web.Request) -> web.Response:
            calls.append((dict(request.headers), await request.json()))
            return web.Response(body=completed(), content_type="text/event-stream")

        source = web.Application()
        source.router.add_post("/v1/responses", upstream)
        async with TestServer(source) as server:
            path = profile_file(tmp_path, str(server.make_url("/v1")))
            app = create_app(
                path, tmp_path / "state", TOKEN, environ={"COURSE_KEY": KEY}
            )
            async with TestClient(TestServer(app)) as client:
                response = await run_request(client)
                assert response.status == 200
                assert "response.completed" in await response.text()
                status = await (
                    await client.get("/v1/runs/api-run", headers=AUTH)
                ).json()
                assert status["upstream_failure"] is None
                assert status["tokens"]["actual"] == 12
                assert status["tokens"]["output_limit"] == 256
                assert KEY not in json.dumps(status)
                assert KEY not in (tmp_path / "state" / "api-run.json").read_text()
        assert len(calls) == 1
        headers, body = calls[0]
        assert headers["Authorization"] == "Bearer " + KEY
        assert headers["X-Eval-Run-Id"] == "api-run"
        assert re.fullmatch(r"[0-9a-f]{24}", headers["X-Client-Request-Id"])
        assert body["model"] == "course-model-id"
        assert body["max_output_tokens"] == 256
        assert KEY not in json.dumps(body)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("first_event", "error"),
    [
        ("response.created", "upstream_generation_timeout"),
        (None, "transport_error"),
        ("error", "transport_error"),
    ],
)
def test_upstream_timeout_preserves_unknown_usage_without_replay(
    tmp_path: Path, first_event: str | None, error: str
) -> None:
    async def scenario() -> None:
        release = asyncio.Event()
        calls = 0
        timeout_s = 0.25

        async def upstream(request: web.Request) -> web.StreamResponse:
            nonlocal calls
            calls += 1
            await request.read()
            if first_event is None:
                await release.wait()
                return web.Response()
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            await response.write(encode_event({"type": first_event}))
            await release.wait()
            return response

        source = web.Application()
        source.router.add_post("/v1/responses", upstream)
        async with TestServer(source) as server:
            path = profile_file(
                tmp_path, str(server.make_url("/v1")), timeout_s=timeout_s
            )
            app = create_app(
                path, tmp_path / "state", TOKEN, environ={"COURSE_KEY": KEY}
            )
            try:
                async with TestClient(TestServer(app)) as client:
                    response = await run_request(client)
                    if first_event is None:
                        assert response.status == 502
                        assert await response.json() == {"error": error}
                    else:
                        assert response.status == 200
                        with pytest.raises(ClientPayloadError):
                            await response.read()
                    closed = await client.post("/v1/runs/api-run/close", headers=AUTH)
                    assert closed.status == 200
                    status = await closed.json()
                    assert status["closed"] is True
                    assert status["error"] == error
                    assert status["tokens"]["actual"] is None
                    assert status["tokens"]["reserved"] == 256
                    assert (
                        status["tokens"]["unknown_reason"]
                        == "upstream_usage_unconfirmed"
                    )
                    [trace] = status["request_trace"]
                    assert trace["outcome"] == "timeout"
                    assert trace["duration_s"] >= timeout_s
                    assert trace["tokens"] is None
                    assert calls == 1
            finally:
                release.set()

    asyncio.run(asyncio.wait_for(scenario(), 4))


@pytest.mark.parametrize(
    ("event", "error", "outcome", "actual"),
    [
        ("response.created", "cancelled", "cancelled", None),
        ("response.completed", None, "success", 12),
        ("error", "transport_error", "transport_error", None),
    ],
)
def test_downstream_disconnect_during_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    event: str,
    error: str | None,
    outcome: str,
    actual: int | None,
) -> None:
    async def scenario() -> None:
        calls = 0
        downstream_transport: asyncio.BaseTransport | None = None
        original_write = web.StreamResponse.write

        @web.middleware
        async def capture_transport(
            request: web.Request,
            handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
        ) -> web.StreamResponse:
            nonlocal downstream_transport
            if request.path.endswith("/responses"):
                downstream_transport = request.transport
            return await handler(request)

        async def disconnect_before_write(
            response: web.StreamResponse, data: bytes | bytearray | memoryview
        ) -> None:
            assert downstream_transport is not None
            downstream_transport.close()
            await original_write(response, data)

        async def upstream(request: web.Request) -> web.Response:
            nonlocal calls
            calls += 1
            await request.read()
            return web.Response(
                body=completed()
                if event == "response.completed"
                else encode_event({"type": event}),
                content_type="text/event-stream",
            )

        source = web.Application()
        source.router.add_post("/v1/responses", upstream)
        monkeypatch.setattr(web.StreamResponse, "write", disconnect_before_write)
        async with TestServer(source) as server:
            path = profile_file(tmp_path, str(server.make_url("/v1")))
            app = create_app(
                path, tmp_path / "state", TOKEN, environ={"COURSE_KEY": KEY}
            )
            app.middlewares.append(capture_transport)
            async with TestClient(TestServer(app)) as client:
                with pytest.raises((ClientPayloadError, ServerDisconnectedError)):
                    response = await run_request(client)
                    await response.read()
                closed = await client.post("/v1/runs/api-run/close", headers=AUTH)
                assert closed.status == 200
                status = await closed.json()
                assert status["closed"] is True
                assert status["error"] == error
                assert status["tokens"]["actual"] == actual
                assert status["tokens"]["reserved"] == (256 if actual is None else 0)
                if event == "error":
                    assert status["upstream_failure"]["sse_error"] is True
                else:
                    assert status["upstream_failure"] is None
                [trace] = status["request_trace"]
                assert trace["outcome"] == outcome
                if actual is None:
                    assert trace["tokens"] is None
                else:
                    assert trace["tokens"]["actual"] == actual
                assert calls == 1

    asyncio.run(asyncio.wait_for(scenario(), 4))


@pytest.mark.parametrize(
    ("kind", "details", "reason"),
    [
        (
            "response.failed",
            {"error": {"code": "rate_limit_exceeded"}},
            "rate_limit_exceeded",
        ),
        ("response.failed", {"error": {"code": KEY}}, None),
        (
            "response.incomplete",
            {"incomplete_details": {"reason": "max_output_tokens"}},
            "max_output_tokens",
        ),
        ("response.completed", {}, None),
    ],
)
def test_terminal_provider_diagnostics_record_only_known_values(
    tmp_path: Path, kind: str, details: dict, reason: str | None
) -> None:
    async def scenario() -> None:
        calls = []
        event = encode_event(
            {
                "type": kind,
                "response": {"usage": None, "output": [KEY], **details},
            }
        )
        if kind == "response.incomplete":
            event = encode_event({"type": "error", "code": "server_error"}) + event

        async def upstream(request: web.Request) -> web.Response:
            calls.append(request.headers["X-Client-Request-Id"])
            return web.Response(
                body=event,
                content_type="text/event-stream",
                headers={"x-request-id": PROVIDER_REQUEST_ID},
            )

        source = web.Application()
        source.router.add_post("/responses", upstream)
        async with TestServer(source) as server:
            path = profile_file(tmp_path, str(server.make_url("")))
            app = create_app(
                path, tmp_path / "state", TOKEN, environ={"COURSE_KEY": KEY}
            )
            async with TestClient(TestServer(app)) as client:
                response = await run_request(client)
                assert response.status == 200 and await response.read() == event
                status = await (
                    await client.get("/v1/runs/api-run", headers=AUTH)
                ).json()
                expected: dict[str, str | bool] = {
                    "terminal_event": kind,
                    "client_request_id": calls[0],
                    "provider_request_id": PROVIDER_REQUEST_ID,
                }
                if kind == "response.incomplete":
                    expected["sse_error"] = True
                if reason is not None:
                    expected["reason"] = reason
                assert status["upstream_failure"] == expected
                assert status["error"] == (
                    "upstream_usage_unconfirmed"
                    if kind == "response.completed"
                    else "provider_error"
                )
                assert status["tokens"]["actual"] is None
                assert (
                    status["tokens"]["unknown_reason"] == "upstream_usage_unconfirmed"
                )
                assert status["tokens"]["reserved"] == 256
                persisted = (tmp_path / "state" / "api-run.json").read_text()
                assert json.loads(persisted)["upstream_failure"] == expected
                assert KEY not in persisted and KEY not in json.dumps(status)
        assert len(calls) == 1

    asyncio.run(scenario())


def test_standalone_sse_error_is_diagnostic_and_does_not_finish_run(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        calls = []

        async def upstream(request: web.Request) -> web.Response:
            calls.append(request.headers["X-Client-Request-Id"])
            return web.Response(
                body=encode_event(
                    {"type": "error", "code": "server_error", "message": KEY}
                ),
                content_type="text/event-stream",
                headers={"x-request-id": f"req_{KEY}"},
            )

        source = web.Application()
        source.router.add_post("/responses", upstream)
        async with TestServer(source) as server:
            path = profile_file(tmp_path, str(server.make_url("")))
            app = create_app(
                path, tmp_path / "state", TOKEN, environ={"COURSE_KEY": KEY}
            )
            async with TestClient(TestServer(app)) as client:
                response = await run_request(client)
                assert response.status == 200
                with pytest.raises(ClientPayloadError):
                    await response.read()
                status = await (
                    await client.get("/v1/runs/api-run", headers=AUTH)
                ).json()
                assert status["upstream_failure"] == {
                    "client_request_id": calls[0],
                    "sse_error": True,
                    "reason": "server_error",
                }
                assert status["error"] == "transport_error"
                assert status["tokens"]["actual"] is None
                assert status["tokens"]["reserved"] == 256
                assert KEY not in (tmp_path / "state" / "api-run.json").read_text()
        assert len(calls) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("status", [401, 403, 307])
def test_auth_failure_and_redirect_never_replay_or_leak(
    tmp_path: Path, status: int
) -> None:
    async def scenario() -> None:
        calls = []

        async def upstream(request: web.Request) -> web.Response:
            calls.append((request.path, request.headers["X-Client-Request-Id"]))
            return web.Response(
                status=status,
                text=KEY,
                headers={"Location": "/stolen", "x-request-id": PROVIDER_REQUEST_ID},
            )

        source = web.Application()
        source.router.add_post("/responses", upstream)
        source.router.add_post("/stolen", upstream)
        async with TestServer(source) as server:
            path = profile_file(tmp_path, str(server.make_url("")))
            app = create_app(
                path, tmp_path / "state", TOKEN, environ={"COURSE_KEY": KEY}
            )
            async with TestClient(TestServer(app)) as client:
                response = await run_request(client)
                assert response.status == 502
                assert KEY not in await response.text()
                saved = (tmp_path / "state" / "api-run.json").read_text()
                assert KEY not in saved
                assert json.loads(saved)["upstream_failure"] == {
                    "http_status": status,
                    "mentioned_parameters": [],
                    "client_request_id": calls[0][1],
                    "provider_request_id": PROVIDER_REQUEST_ID,
                }
        assert [path for path, _ in calls] == ["/responses"]

    asyncio.run(scenario())


def test_unknown_protocol_rejected_before_run_open(tmp_path: Path) -> None:
    async def scenario() -> None:
        path = profile_file(tmp_path, "https://example.test", "unsupported")
        state = tmp_path / "state"
        app = create_app(path, state, TOKEN, environ={"COURSE_KEY": KEY})
        async with TestClient(TestServer(app)) as client:
            preflight = await client.get("/v1/profiles/course-provider", headers=AUTH)
            opened = await client.post("/v1/runs/attempt", headers=AUTH, json=RUN)
            for response in (preflight, opened):
                assert response.status == 422
                assert await response.json() == {"error": "unsupported_protocol"}
            assert not list(state.iterdir())

    asyncio.run(scenario())


def test_siwc_proxy_preserves_tool_history_and_uses_fixed_official_origin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        token_path = tmp_path / "access-token"
        token_path.write_text(KEY + "\n")
        env = {
            "MODEL_ID": "gpt-6.1-terra",
            "MODEL_ENDPOINT": "https://unrelated.example/v1",
            "SIWC_TOKEN_FILE": str(token_path),
        }
        proxy = Proxy(
            load_profiles(Path("config/profiles.json"), env),
            tmp_path / "state",
            TOKEN,
            environ=env,
        )
        profile = await proxy.verify("chatgpt_plan")
        ledger = Ledger.create(
            proxy.state_dir / "run.json",
            profile.snapshot(),
            RunBinding("a" * 32, "b" * 32),
        )
        proxy.ledgers["run"] = ledger
        system = {"role": "system", "content": "Use the tool when requested."}
        tool_call = {
            "type": "function_call",
            "name": "exec_command",
            "arguments": '{"cmd":"pwd"}',
            "call_id": "call_1",
        }
        tool_output = {
            "type": "function_call_output",
            "call_id": "call_1",
            "output": "result",
        }
        tools = [
            {
                "type": "function",
                "name": "exec_command",
                "parameters": {"type": "object"},
            },
            {"type": "custom", "name": "apply_patch", "format": {"type": "text"}},
        ]
        body = {
            "model": profile.model,
            "stream": True,
            "store": True,
            "input": [system, tool_call, tool_output],
            "tools": tools,
            "max_output_tokens": 256,
            "metadata": {"sentinel": "local-only"},
            "reasoning": {"effort": "medium"},
            "include": ["reasoning.encrypted_content"],
        }

        request = SimpleNamespace(
            match_info={"proxy_ref": "run"},
            headers={"Authorization": "Bearer " + ledger.inference_token},
            json=AsyncMock(return_value=body),
        )

        post = AsyncMock()
        proxy.session = SimpleNamespace(post=post)

        async def forward(
            _request: object,
            selected: Profile,
            upstream_body: dict,
            run: Ledger,
            request_id: str,
            credential: str | None,
        ) -> web.Response:
            assert run.tokens()["actual"] is None and run.tokens()["reserved"] == 0
            await proxy.post_model(
                selected, upstream_body, "run", request_id, credential
            )
            run.settle(request_id, {"input_tokens": 10, "output_tokens": 500})
            return web.Response()

        monkeypatch.setattr(proxy, "forward", forward)
        assert (await proxy.responses(request)).status == 200
        (destination,) = post.call_args.args
        assert destination == "https://api.openai.com/v1/responses"
        wire = post.call_args.kwargs
        assert wire["headers"]["Authorization"] == "Bearer " + KEY
        assert wire["allow_redirects"] is False
        assert wire["json"] == {
            "model": profile.model,
            "stream": True,
            "store": False,
            "input": [
                {"type": "additional_tools", "role": "developer", "tools": tools},
                {**system, "role": "developer"},
                tool_call,
                tool_output,
            ],
            "reasoning": body["reasoning"],
            "include": body["include"],
        }
        assert ledger.tokens()["actual"] == 510
        assert ledger.tokens()["output_limit"] is None
        assert KEY not in ledger.path.read_text()
        body["conversation"] = "must-not-be-silently-ignored"
        with pytest.raises(ValueError, match="unsupported_siwc_parameter"):
            await proxy.responses(request)
        assert ledger.data["error"] == "invalid_responses_request"
        post.assert_awaited_once()

    asyncio.run(scenario())


def test_siwc_subscription_errors_keep_only_the_documented_code(tmp_path: Path) -> None:
    async def scenario() -> None:
        code = "subscription_sharing_usage_unavailable"
        payload = {"error": {"code": code, "message": KEY}}
        observer = SSEObserver()
        observer.feed(encode_event({"type": "error", "code": code, "message": KEY}))
        observer.feed(encode_event({"type": "response.failed", "response": payload}))
        assert observer.failure_details() == {
            "terminal_event": "response.failed",
            "sse_error": True,
            "reason": code,
        }

        env = {"MODEL_ID": "gpt-6-luna"}
        profiles = load_profiles(Path("config/profiles.json"), env)
        proxy = Proxy(profiles, tmp_path, TOKEN, environ=env)
        ledger = Ledger.create(
            tmp_path / "run.json",
            profiles["chatgpt_plan"].snapshot(),
            RunBinding("a" * 32, "b" * 32),
        )
        content = asyncio.StreamReader()
        raw = json.dumps(payload).encode()
        content.feed_data(raw[:14])
        rejection = asyncio.create_task(
            proxy.record_rejection(
                SimpleNamespace(status=429, content=content), ledger, {}
            )
        )
        await asyncio.sleep(0)
        content.feed_data(raw[14:])
        content.feed_eof()
        await rejection
        assert ledger.data["upstream_failure"] == {
            "http_status": 429,
            "mentioned_parameters": [],
            "reason": code,
        }
        assert KEY not in ledger.path.read_text()

    asyncio.run(scenario())

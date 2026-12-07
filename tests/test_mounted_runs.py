import asyncio
import hashlib
import json
import os
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import ClientConnectionError, web

from contracts import ContractError
from contracts.mounted import validate_mounted
from contracts.tool_evidence import CommandEvidenceRule
from services.common import http as common_http
from services.gateway import mounted_runs
from services.gateway import sessions as gateway_sessions
from services.gateway.clients import RemoteError
from services.gateway.mounted_runs import EventLog, MountedRuns, command_events
from services.gateway.runtime import Runtime
from services.gateway.sessions import MountedSession, MountedSessions, SessionError
from services.gateway.store import RunStore

SESSION = "a" * 32
RUN = "b" * 32
RULE_TASK = "probe.rule"
RULE = CommandEvidenceRule("probe_marker", "fixture-private-command", "/work/fixture")
PROFILE = {
    "name": "mock",
    "model": "mock",
    "endpoint": "http://mock-provider:8080",
    "protocol": "responses",
    "auth": "none",
    "timeout_s": 30,
    "output_limit": 1000,
    "budget_mode": "strict",
    "budget_mechanism": "mock-utf8-quarter-v1",
    "enabled": True,
    "api_key_env": None,
}


class Sessions:
    profile_snapshot = PROFILE

    def start_watch(self, controller: MountedRuns) -> None:
        pass

    def owned(self, request: object) -> SimpleNamespace:
        return SimpleNamespace(
            session_id=SESSION,
            manager_handle="1" * 48,
            profile="mock",
            profile_snapshot=self.profile_snapshot,
            state="ready",
        )

    @asynccontextmanager
    async def locked(self, request):
        yield self.owned(request)


class Service:
    url = "http://mock"

    def __init__(self, response=None):
        self.response = response
        self.calls = []
        self.launches: list[dict] = []

    async def request(self, method, endpoint, data=None, timeout=None):
        self.calls.append((method, endpoint))
        if endpoint == "/v1/runs" and self.response is not None:
            self.launches.append(data)
            return {
                "version": "v1",
                "run_id": data["request"]["run_id"],
                "accepted": True,
            }
        if self.response is None:
            raise RemoteError(404, "not_found")
        return self.response


def runtime(tmp_path: Path, proxy=None, *, limit: int = 1_000_000) -> Runtime:
    return Runtime(
        RunStore(tmp_path, limit),
        Service(),
        Service(),
        proxy or Service(),
        "testing",
        {},
    )


def trace_records(service: Runtime) -> list[dict]:
    trace = service.trace.root / f"{SESSION}.jsonl"
    return [json.loads(line) for line in trace.read_text().splitlines()]


@pytest.mark.parametrize("body_arrives", [False, True])
def test_run_body_read_does_not_block_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, body_arrives: bool
) -> None:
    monkeypatch.setattr(
        common_http, "REQUEST_BODY_TIMEOUT", 2 if body_arrives else 0.05
    )

    async def scenario() -> None:
        service = runtime(tmp_path)
        sessions = MountedSessions(service, Service(), 2222)
        controller = MountedRuns(service, sessions)
        token = "gateway-test-token-not-secret-0000"
        proof = "b" * 64
        sessions._accept(
            MountedSession(
                SESSION,
                "mock",
                "rw",
                hashlib.sha256(proof.encode()).hexdigest(),
                "c" * 64,
                "d" * 32,
                PROFILE,
                prepare_deadline=1,
                state="ready",
                manager_handle="1" * 48,
            )
        )
        reading, received, read_finished = (asyncio.Event() for _ in range(3))

        async def read_body() -> dict[str, object]:
            reading.set()
            try:
                await received.wait()
                return {
                    "version": "v1",
                    "run_id": RUN,
                    "timeout_s": 30,
                    "prompt": "test",
                }
            finally:
                read_finished.set()

        request = SimpleNamespace(
            method="POST",
            match_info={"session_id": SESSION},
            headers={"Authorization": f"Bearer {token}", "X-Session-Proof": proof},
            json=read_body,
        )
        pending = asyncio.create_task(
            common_http.authenticated(token, version="v1")(
                request,
                partial(gateway_sessions.session_errors, handler=controller.start),
            )
        )
        try:
            await asyncio.wait_for(reading.wait(), timeout=1)
            assert not sessions._lock(SESSION).locked()
            close = await asyncio.wait_for(sessions.close(request, runs=controller), 1)
            assert close.status == 200 and json.loads(close.body)["state"] == "closed"
            if body_arrives:
                received.set()
                response = await asyncio.wait_for(pending, timeout=1)
                assert response.status == 409
                assert json.loads(response.body) == {
                    "version": "v1",
                    "error": "workspace_not_ready",
                }
            else:
                response = await asyncio.wait_for(pending, timeout=1)
                assert response.status == 408
                assert json.loads(response.body)["error"] == "request_body_timeout"
            assert read_finished.is_set()
            assert not list(controller.root.iterdir())
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    asyncio.run(scenario())


def test_invalid_unicode_and_invalid_id_never_reserve_work(tmp_path: Path) -> None:
    service = runtime(tmp_path)

    async def invalid_json():
        return {"version": "v1", "run_id": RUN, "timeout_s": 10, "prompt": chr(0xD800)}

    controller = MountedRuns(service, Sessions())
    with pytest.raises(UnicodeError):
        asyncio.run(controller.start(SimpleNamespace(json=invalid_json)))
    assert service.store.disk.used() == 0
    assert not list(controller.root.iterdir())
    with pytest.raises(ContractError):
        validate_mounted("id", RUN + "\n")


def test_recovery_stores_one_interrupted_result_without_run_replay(
    tmp_path: Path,
) -> None:
    controller = MountedRuns(runtime(tmp_path), Sessions())
    session = SimpleNamespace(
        session_id=SESSION,
        manager_handle="1" * 48,
        profile="mock",
        profile_snapshot=PROFILE,
    )
    controller._open(session, {"run_id": RUN}, "f" * 64)
    controller._save_cursor(controller._receipt(SESSION, RUN), 3)
    restarted = MountedRuns(controller.runtime, Sessions())
    asyncio.run(restarted.recover(web.Application()))
    first = restarted._receipt(SESSION, RUN)["result"]
    asyncio.run(restarted.recover(web.Application()))
    assert first == restarted._receipt(SESSION, RUN)["result"]
    assert first["execution_status"] == "interrupted"
    assert first["provider_snapshot"] == PROFILE
    assert first["last_seq"] == 4
    assert first["writers_stopped"] is False
    assert [action for action, _ in restarted.runtime.harness.calls] == ["GET"]
    assert all(
        endpoint.endswith(("/collect", "/close"))
        for method, endpoint in restarted.runtime.manager.calls
        + restarted.runtime.proxy.calls
    )
    final_events = [
        event
        for event in trace_records(restarted.runtime)
        if event["operation"] == "run_result"
    ]
    (terminal,) = final_events
    assert terminal["outcome"] == "interrupted"
    assert terminal["timestamp"] == first["finished_at"]


@pytest.mark.parametrize(
    ("obsolete", "incomplete_snapshot"),
    [("receipt", False), ("receipt", True), ("result", False)],
    ids=["missing-snapshot", "empty-snapshot", "legacy-terminal-evidence"],
)
def test_obsolete_run_state_is_refused_without_rewriting(
    tmp_path: Path,
    obsolete: str,
    incomplete_snapshot: bool,
) -> None:
    controller = MountedRuns(runtime(tmp_path), Sessions())
    session = SimpleNamespace(
        session_id=SESSION,
        manager_handle="1" * 48,
        profile="mock",
        profile_snapshot=PROFILE,
    )
    receipt = controller._open(session, {"run_id": RUN}, "f" * 64)
    path = controller.root / RUN / f"{obsolete}.json"
    if obsolete == "receipt":
        state = json.loads(path.read_text())
        if incomplete_snapshot:
            state["profile_snapshot"] = {}
        else:
            del state["profile_snapshot"]
    else:
        state = controller._result(receipt)
        state["evidence"] = {"codex_version": "0.159.3"}
    previous = json.dumps(state).encode()
    path.write_bytes(previous)

    with pytest.raises(SessionError, match=f"invalid_mounted_{obsolete}"):
        controller._receipt(SESSION, RUN)
    with pytest.raises(SessionError, match=f"invalid_mounted_{obsolete}"):
        asyncio.run(controller.recover(web.Application()))
    assert path.read_bytes() == previous
    assert not (
        controller.runtime.manager.calls
        or controller.runtime.harness.calls
        or controller.runtime.proxy.calls
    )


@pytest.mark.parametrize(
    "crash_at",
    ["first_reserve", "run_directory", "pending_receipt", "committed_receipt"],
)
def test_recovery_removes_only_abandoned_run_state(
    tmp_path: Path, crash_at: str
) -> None:
    service = runtime(tmp_path)
    controller = MountedRuns(service, Sessions())
    prefix = f"mount-v1-{SESSION}-{RUN}"
    status_reserve = tmp_path / f"{prefix}-status.reserve"
    final_reserve = tmp_path / f"{prefix}.reserve"
    run_directory = controller.root / RUN
    receipt = run_directory / "receipt.json"
    accepted = crash_at == "committed_receipt"
    unrelated = service.store.disk.reserve("unrelated", 1024)
    foreign_directory = controller.root / ("c" * 32)
    foreign_directory.mkdir()
    (foreign_directory / "result.json").write_text("{}")
    foreign_reserve = service.store.disk.reserve(
        f"mount-v1-{SESSION}-{foreign_directory.name}", 1024
    )

    async def request() -> dict:
        return {
            "version": "v1",
            "run_id": RUN,
            "prompt": "verify receipt crash",
            "timeout_s": 1,
        }

    pid = os.fork()
    if pid == 0:
        if crash_at == "first_reserve":
            original_reserve = service.store.disk.reserve

            def reserve_then_exit(name: str, size: int) -> Path:
                reserve = original_reserve(name, size)
                if reserve == status_reserve:
                    os._exit(47)
                return reserve

            service.store.disk.reserve = reserve_then_exit
        elif crash_at == "run_directory":
            original_sync = mounted_runs.sync_directory

            def sync_then_exit(directory: Path) -> None:
                original_sync(directory)
                if directory == controller.root:
                    os._exit(47)

            mounted_runs.sync_directory = sync_then_exit
        elif crash_at == "pending_receipt":
            original_replace = os.replace

            def exit_before_replace(source: Path, destination: Path) -> None:
                if destination == receipt:
                    os._exit(47)
                original_replace(source, destination)

            os.replace = exit_before_replace
        else:
            original_write = service.store.disk.write_reserved

            def commit_then_exit(
                reserve: Path, destination: Path, value: object
            ) -> None:
                original_write(reserve, destination, value)
                if destination == receipt:
                    os._exit(47)

            service.store.disk.write_reserved = commit_then_exit
        asyncio.run(controller.start(SimpleNamespace(json=request)))
        os._exit(99)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 47
    assert status_reserve.is_file()
    assert final_reserve.is_file() == (crash_at != "first_reserve")
    assert run_directory.is_dir() == (crash_at != "first_reserve")
    assert (run_directory / "receipt.json.pending").is_file() == (
        crash_at == "pending_receipt"
    )
    assert receipt.is_file() == accepted

    restarted_service = runtime(tmp_path)
    restarted = MountedRuns(restarted_service, Sessions())
    restarted_service.trace.prune_orphans(
        tmp_path / ".mounted-sessions", restarted.root
    )
    asyncio.run(restarted.recover(web.Application()))

    assert not status_reserve.exists()
    assert not final_reserve.exists()
    assert run_directory.exists() == accepted
    assert not list(tmp_path.glob("gateway-trace-reservation-*.reserve"))
    assert unrelated.is_file()
    assert foreign_reserve.is_file()
    assert (foreign_directory / "result.json").read_text() == "{}"

    async def retry() -> None:
        response = await restarted.start(SimpleNamespace(json=request))
        if accepted:
            assert response.status == 200
            assert (
                json.loads(response.body)["result"]["execution_status"] == "interrupted"
            )
            assert not restarted.active
            return
        assert response.status == 202
        _, task = restarted.active[SESSION]
        await task

    asyncio.run(retry())
    assert receipt.is_file()


def test_run_rejects_insufficient_trace_budget_before_dispatch(tmp_path: Path) -> None:
    service = runtime(tmp_path, limit=350_000)
    controller = MountedRuns(service, Sessions())

    async def request() -> dict:
        return {"version": "v1", "run_id": RUN, "prompt": "test", "timeout_s": 1}

    rejected = asyncio.run(
        gateway_sessions.session_errors(
            SimpleNamespace(method="POST", json=request), controller.start
        )
    )
    assert rejected.status == 507
    assert not list(controller.root.iterdir())
    assert service.store.disk.used() == 0
    assert not (service.manager.calls or service.harness.calls or service.proxy.calls)


@pytest.mark.parametrize(
    ("proxy_error", "expected_errors"),
    [("auth_error", ["auth_error"]), ("cancelled", [])],
)
def test_proxy_outcome_cannot_replace_timeout(
    tmp_path: Path, proxy_error: str, expected_errors: list[str]
) -> None:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    proxy = Service(
        {
            **identity,
            "provider_snapshot": PROFILE,
            "tokens": {"actual": None},
            "error": proxy_error,
            "closed": True,
        }
    )
    controller = MountedRuns(runtime(tmp_path, proxy), Sessions())
    result = {"execution_status": "timeout", "errors": []}
    asyncio.run(
        controller._close_proxy(
            {
                **identity,
                "profile_snapshot": PROFILE,
                "proxy_ref": "x",
                "task_id": None,
            },
            result,
        )
    )
    assert result["execution_status"] == "timeout"
    assert [error["code"] for error in result["errors"]] == expected_errors
    assert result["proxy_closed"]


def test_executor_loss_cancels_only_its_active_turn_and_keeps_transport_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    service = runtime(tmp_path)
    manager_identity = {
        **identity,
        "project_id": service.project_id,
        "handle": "1" * 48,
    }
    transport = {
        "stage": "execution",
        "code": "transport_error",
        "message": "Прерван обмен с exec-server",
    }
    service.manager.response = {
        **manager_identity,
        "collection_status": "complete",
        "writers_stopped": True,
        "execution_started": True,
        "errors": [transport],
    }
    service.proxy.response = {
        **identity,
        "provider_snapshot": PROFILE,
        "model": "mock",
        "inference_token": "mock",
        "closed": True,
        "tokens": service.unknown_tokens(PROFILE, "not_started"),
        "error": "budget_exceeded",
    }
    service.harness.response = {**identity, "done": False}
    controller = MountedRuns(service, Sessions())
    watcher = MountedSessions(service, Service(), 2222)
    record = MountedSession(
        SESSION,
        "mock",
        "rw",
        "c" * 64,
        "d" * 64,
        "e" * 32,
        PROFILE,
        prepare_deadline=1,
        state="ready",
        mount_requested=True,
        manager_handle="1" * 48,
    )
    manager_status = {**manager_identity, "state": "executing", "errors": [transport]}

    async def lookup(_record: MountedSession) -> dict:
        return manager_status

    monkeypatch.setattr(watcher, "_lookup", lookup)
    original_request = service.harness.request

    async def harness_request(
        method: str, path: str, data: dict | None = None, timeout: float | None = None
    ) -> dict:
        if method == "GET" and not service.harness.response["done"]:
            manager_status["run_id"] = "f" * 32
            assert (await watcher._reconcile(record, controller)).state == "ready"
            assert (SESSION, RUN) not in controller.cancelled
            manager_status["run_id"] = RUN
            assert (await watcher._reconcile(record, controller)).state == "ready"
        if method == "POST" and path.endswith("/cancel"):
            service.harness.response = {
                **identity,
                "done": True,
                "execution_status": "cancelled",
                "released": True,
            }
        return await original_request(method, path, data, timeout)

    monkeypatch.setattr(service.harness, "request", harness_request)

    async def request() -> dict:
        return {"version": "v1", "run_id": RUN, "prompt": "test", "timeout_s": 1}

    async def run() -> None:
        assert (await controller.start(SimpleNamespace(json=request))).status == 202
        async with asyncio.timeout(2):
            await controller.active[SESSION][1]

    asyncio.run(run())
    result = controller._receipt(SESSION, RUN)["result"]
    assert result["execution_status"] == "transport_error"
    assert result["collection_status"] == "complete"
    assert result["proxy_closed"] and result["harness_released"]
    assert [error["code"] for error in result["errors"]] == [
        "transport_error",
        "budget_exceeded",
    ]
    assert sum(path.endswith("/cancel") for _, path in service.harness.calls) == 1
    assert not controller.executor_losses


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        ("provider_error", "provider_error"),
        ("provider_budget_violation", "provider_error"),
        ("transport_error", "transport_error"),
        ("upstream_generation_timeout", "timeout"),
    ],
)
def test_proxy_failure_overrides_apparent_harness_success(
    tmp_path: Path, error: str, outcome: str
) -> None:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    proxy = Service(
        {
            **identity,
            "provider_snapshot": PROFILE,
            "tokens": {"actual": None},
            "error": error,
            "closed": True,
        }
    )
    controller = MountedRuns(runtime(tmp_path, proxy), Sessions())
    result = {"execution_status": "success", "errors": []}
    asyncio.run(
        controller._close_proxy(
            {
                **identity,
                "profile_snapshot": PROFILE,
                "proxy_ref": "x",
                "task_id": None,
            },
            result,
        )
    )
    assert result["execution_status"] == outcome
    assert result["errors"][0]["code"] == error


@pytest.mark.parametrize(
    ("failure", "outcome", "detail"),
    [
        (ClientConnectionError(), "transport_error", None),
        (ConnectionResetError(), "transport_error", None),
        (ValueError(), "transport_error", None),
        (TimeoutError(), "timeout", None),
        (RemoteError(409, "busy"), "sandbox_error", "busy"),
        (
            RemoteError(502, "workspace_mount_lost"),
            "sandbox_error",
            "workspace_mount_lost",
        ),
        (RemoteError(507, "storage_budget_exceeded"), "storage_budget_exceeded", None),
    ],
)
def test_manager_reserve_failure_has_one_terminal_result(
    tmp_path: Path, failure: Exception, outcome: str, detail: str | None
) -> None:
    service = runtime(tmp_path)
    controller = MountedRuns(service, Sessions())
    manager_calls: list[tuple[str, str]] = []

    async def manager_request(
        method: str, path: str, body: dict, timeout: float = 30
    ) -> dict:
        manager_calls.append((method, path.rsplit("/", 1)[-1]))
        if path.endswith("/runs"):
            raise failure
        return {
            "version": "v1",
            "project_id": service.project_id,
            "session_id": SESSION,
            "run_id": RUN,
            "collection_status": "complete",
            "writers_stopped": True,
            "execution_started": False,
            "errors": [],
        }

    service.manager.request = manager_request

    async def request() -> dict:
        return {"version": "v1", "run_id": RUN, "prompt": "test", "timeout_s": 1}

    async def run() -> dict:
        initial = await controller.start(SimpleNamespace(json=request))
        assert initial.status == 202
        await controller.active[SESSION][1]
        repeated = await controller.start(SimpleNamespace(json=request))
        assert repeated.status == 200
        return json.loads(repeated.body)

    status = asyncio.run(run())
    validate_mounted("run_status", status)
    result = status["result"]
    assert result["execution_status"] == outcome
    if detail is not None:
        assert detail in {error["code"] for error in result["errors"]}
    assert list(controller.logs[(SESSION, RUN)].events) == [
        {"version": "v1", "type": "result", "seq": 1, "result": result}
    ]
    expected_calls = [("POST", "runs")]
    if outcome != "storage_budget_exceeded":
        expected_calls.append(("POST", "collect"))
    assert manager_calls == expected_calls
    assert not (service.harness.calls or service.proxy.calls)


@pytest.mark.parametrize("execution_status", ["timeout", "cancelled", "success"])
def test_mount_loss_during_collection_preserves_execution_status(
    tmp_path: Path,
    execution_status: str,
) -> None:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    harness = {"name": "codex", "version": "0.159.3", "commit": "a" * 40}
    service = runtime(tmp_path)
    service.manager.response = {
        **identity,
        "project_id": service.project_id,
        "handle": "1" * 48,
        "collection_status": "incomplete",
        "writers_stopped": False,
        "execution_started": True,
        "errors": [
            {
                "stage": "collection",
                "code": "workspace_mount_lost",
                "message": "Не подтверждена готовность /work",
            }
        ],
    }
    service.harness.response = {
        **identity,
        "done": True,
        "execution_status": execution_status,
        "released": True,
        "harness_provenance": harness,
        "events": [
            {
                "type": "commandExecution",
                "phase": "completed",
                "item_id": "a" * 64,
                "exit_code": 1,
                "command": "private-command",
            },
            {
                "type": "fileChange",
                "phase": "completed",
                "item_id": "b" * 64,
                "status": "failed",
                "path": "private-path",
            },
        ],
    }
    service.proxy.response = {
        **identity,
        "provider_snapshot": PROFILE,
        "model": "mock",
        "inference_token": "mock",
        "closed": True,
        "tokens": service.unknown_tokens(PROFILE, "not_started"),
    }
    controller = MountedRuns(service, Sessions())

    async def request() -> dict:
        return {"version": "v1", "run_id": RUN, "prompt": "test", "timeout_s": 1}

    async def run() -> None:
        accepted = await controller.start(SimpleNamespace(json=request))
        assert accepted.status == 202
        validate_mounted("run_status", json.loads(accepted.body))
        await controller.active[SESSION][1]

    asyncio.run(run())
    status = controller._public(controller._receipt(SESSION, RUN))
    validate_mounted("run_status", status)
    result = status["result"]
    assert result["harness_provenance"] == harness
    assert "codex_version" not in result["evidence"]
    assert result["execution_status"] == execution_status
    assert result["collection_status"] == "incomplete"
    assert result["continuation_ready"] is False
    assert controller.unsafe_sessions[SESSION] == "mount_lost"
    error_codes = {error["code"] for error in result["errors"]}
    assert "workspace_mount_lost" in error_codes
    assert "transport_error" not in error_codes
    tool, edit, terminal = controller.logs[(SESSION, RUN)].events
    assert tool["type"] == "tool"
    assert edit["tool"]["status"] == "failed" and "path" not in edit["tool"]
    assert terminal == {"version": "v1", "type": "result", "seq": 3, "result": result}
    entries = trace_records(service)
    assert [(entry["operation"], entry["outcome"]) for entry in entries] == [
        ("run_start", "started"),
        ("sandbox_reserve", "success"),
        ("harness_start", "success"),
        ("tool_command", "command_error"),
        ("tool_file_change", "failed"),
        ("sandbox_collect", "incomplete"),
        ("llm_usage", "unknown"),
        ("run_result", execution_status),
    ]
    tool_entry = entries[3]
    assert tool_entry["tool_id"] == "a" * 64
    assert tool_entry["duration_s"] is None
    assert "private-command" not in json.dumps(entries)
    assert "private-path" not in json.dumps(entries)


def test_changed_provider_key_environment_never_starts_harness(tmp_path: Path) -> None:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    pinned = {
        **PROFILE,
        "endpoint": "https://provider.test",
        "auth": "api_key",
        "budget_mode": "observed_usage",
        "budget_mechanism": "observed-usage-v1",
        "api_key_env": "ORIGINAL_KEY_NAME",
    }
    sessions = Sessions()
    sessions.profile_snapshot = pinned
    service = runtime(tmp_path)
    service.manager.response = {
        **identity,
        "project_id": service.project_id,
        "handle": "1" * 48,
    }
    service.proxy.response = {
        **identity,
        "provider_snapshot": {**pinned, "api_key_env": "CHANGED_KEY_NAME"},
        "model": pinned["model"],
        "inference_token": "unused-token",
        "closed": True,
        "tokens": service.unknown_tokens(pinned, "not_started"),
    }
    controller = MountedRuns(service, sessions)

    async def request() -> dict:
        return {"version": "v1", "run_id": RUN, "prompt": "test", "timeout_s": 1}

    async def run() -> None:
        accepted = await controller.start(SimpleNamespace(json=request))
        assert accepted.status == 202
        await controller.active[SESSION][1]

    asyncio.run(run())
    result = controller._receipt(SESSION, RUN)["result"]
    assert not service.harness.calls
    assert result["execution_status"] == "provider_error"
    assert "profile_changed" in {error["code"] for error in result["errors"]}
    assert result["provider_snapshot"] == pinned
    assert result["proxy_closed"] is True
    assert result["tokens"]["mode"] == "observed_usage"
    assert result["tokens"]["actual"] is None


@pytest.fixture
def evidence_services(tmp_path: Path) -> Runtime:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    service = runtime(tmp_path)
    service.manager.response = {
        **identity,
        "project_id": service.project_id,
        "handle": "1" * 48,
        "collection_status": "complete",
        "writers_stopped": True,
        "execution_started": False,
        "errors": [],
    }
    service.harness.response = {
        **identity,
        "done": True,
        "execution_status": "cancelled",
        "released": True,
        "evidence_complete": True,
        "thread_id": None,
        "turn_id": None,
    }
    service.proxy.response = {
        **identity,
        "provider_snapshot": PROFILE,
        "model": PROFILE["model"],
        "inference_token": "unused-token",
        "closed": True,
        "tokens": service.unknown_tokens(PROFILE, "not_started"),
    }
    return service


def test_cancel_before_native_turn_keeps_required_evidence_incomplete(
    evidence_services: Runtime,
) -> None:
    sessions = Sessions()
    controller = MountedRuns(
        evidence_services, sessions, command_evidence_rules={RULE_TASK: RULE}
    )
    turn = {"run_id": RUN, "prompt": "test", "timeout_s": 1, "task_id": RULE_TASK}
    receipt = controller._open(sessions.owned(None), turn, "f" * 64)
    asyncio.run(controller._execute(receipt, turn, EventLog()))
    result = controller._receipt(SESSION, RUN)["result"]
    assert result["execution_status"] == "cancelled"
    assert result["evidence_status"] == "incomplete"
    assert "harness_provenance" not in result


def _claim(phase: str, **fields: object) -> dict:
    return {
        "type": "commandExecution",
        "phase": phase,
        "thread_id": "thread-1",
        "turn_id": "turn-1",
        "item_id": "item-1",
        "command_kind": RULE.command_kind,
        "source": "agent",
        **fields,
    }


@pytest.mark.parametrize(
    ("task_id", "capture", "expected"),
    [
        (RULE_TASK, "paired", "complete"),
        (RULE_TASK, "empty", "complete"),
        (RULE_TASK, "unmatched", "incomplete"),
        ("arbitrary.task", "paired", "not_required"),
    ],
)
def test_only_configured_rule_is_sent_and_exposed_as_safe_marker(
    evidence_services: Runtime,
    task_id: str,
    capture: str,
    expected: str,
) -> None:
    service = evidence_services
    native = service.harness.response
    native.update(
        execution_status="success",
        thread_id="thread-1",
        turn_id="turn-1",
        harness_provenance={"name": "codex", "version": "0.159.3", "commit": "a" * 40},
        events={
            "paired": [
                _claim("started", command=RULE.command),
                _claim("completed", exit_code=7, cwd=RULE.cwd),
            ],
            "empty": [],
            "unmatched": [_claim("completed", exit_code=0)],
        }[capture],
    )
    sessions = Sessions()
    controller = MountedRuns(
        service, sessions, command_evidence_rules={RULE_TASK: RULE}
    )
    turn = {
        "version": "v1",
        "run_id": RUN,
        "prompt": "test",
        "timeout_s": 1,
        "task_id": task_id,
    }

    async def execute() -> dict:
        async def read_body() -> dict:
            return turn

        async def untrusted_body() -> dict:
            return {**turn, "command_evidence_rule": {"command_kind": "forged"}}

        with pytest.raises(ContractError):
            await controller.start(SimpleNamespace(json=untrusted_body))
        assert not service.harness.launches
        accepted = await controller.start(SimpleNamespace(json=read_body))
        assert accepted.status == 202
        await controller.active[SESSION][1]
        return json.loads(accepted.body)

    accepted = asyncio.run(execute())
    result = controller._receipt(SESSION, RUN)["result"]
    (launch,) = service.harness.launches
    public = json.dumps(
        [accepted, result, list(controller.logs[(SESSION, RUN)].events)]
    )
    assert RULE.command not in public and RULE.cwd not in public
    assert "command_evidence_" not in public
    receipt = (controller.root / RUN / "receipt.json").read_text()
    assert RULE.command not in receipt and RULE.cwd not in receipt
    assert result["evidence_status"] == expected
    assert (RULE.command_kind in public) == (
        task_id == RULE_TASK and capture == "paired"
    )
    if task_id == RULE_TASK:
        assert launch["command_evidence_rule"] == {
            "command_kind": RULE.command_kind,
            "command": RULE.command,
            "cwd": RULE.cwd,
        }
        assert json.loads(receipt)["command_evidence_kind"] == RULE.command_kind
    else:
        assert launch["command_evidence_rule"] is None
        assert "command_evidence_kind" not in receipt


@pytest.mark.parametrize(
    ("raw", "intact"),
    [
        ([], True),
        ([_claim("started"), _claim("completed", exit_code=0)], True),
        ([_claim("started"), _claim("completed", exit_code=9)], True),
        ([_claim("completed", exit_code=0)], False),
        ([_claim("started")], False),
        ([_claim("started"), _claim("completed", exit_code=True)], False),
        (
            [_claim("started"), _claim("completed", exit_code=0, type="fileChange")],
            False,
        ),
        (
            [_claim("started"), _claim("completed", exit_code=0, source="userShell")],
            False,
        ),
        (
            [
                _claim("started"),
                _claim("completed", exit_code=0, source="unifiedExecStartup"),
            ],
            False,
        ),
        (
            [
                _claim("started"),
                _claim("completed", exit_code=0, command_kind="foreign"),
            ],
            False,
        ),
        ([_claim("started"), _claim("completed", exit_code=0, item_id="other")], False),
        ([_claim("started"), _claim("completed", exit_code=0, turn_id="other")], False),
        (
            [
                _claim("started"),
                _claim("completed", exit_code=0),
                _claim("completed", exit_code=0),
            ],
            False,
        ),
    ],
)
def test_evidence_claims_use_ordered_pairs_for_selected_kind(
    raw: list[dict], intact: bool
) -> None:
    snapshot = {"thread_id": "thread-1", "turn_id": "turn-1", "events": raw}
    public, valid = command_events(snapshot, RULE.command_kind)
    assert valid is intact
    marked_completions = [
        e for e in public if e["phase"] == "completed" and "command_kind" in e
    ]
    if intact and raw:
        assert marked_completions == [raw[1]]
    else:
        assert len(marked_completions) <= 1


@pytest.mark.parametrize("recover", [True, False])
def test_pending_rule_keeps_evidence_required_if_config_removed(
    tmp_path: Path, recover: bool
) -> None:
    service, sessions = runtime(tmp_path), Sessions()
    original = MountedRuns(service, sessions, command_evidence_rules={RULE_TASK: RULE})
    turn = {"run_id": RUN, "prompt": "test", "timeout_s": 1, "task_id": RULE_TASK}
    original._open(sessions.owned(None), turn, "f" * 64)
    restarted = MountedRuns(service, sessions)
    receipt = restarted._receipt(SESSION, RUN)
    if recover:
        asyncio.run(restarted.recover(web.Application()))
    else:
        asyncio.run(restarted._execute(receipt, turn, EventLog()))
        assert not service.manager.calls and not service.proxy.calls
    result = restarted._receipt(SESSION, RUN)["result"]
    assert result["evidence_status"] == "incomplete"
    assert result["execution_status"] == (
        "interrupted" if recover else "transport_error"
    )
    assert not service.harness.launches


@pytest.mark.parametrize("confirmed", [True, False])
def test_next_turn_needs_durable_clearance(tmp_path: Path, confirmed: bool) -> None:
    controller = MountedRuns(runtime(tmp_path), Sessions())
    session = SimpleNamespace(
        session_id=SESSION,
        manager_handle="1" * 48,
        profile="mock",
        profile_snapshot=PROFILE,
    )
    receipt = controller._open(session, {"run_id": RUN}, "f" * 64)
    with pytest.raises(SessionError):
        controller._require_prior_clearance(SESSION)
    result = controller._result(receipt)
    result["continuation_ready"] = confirmed
    controller._finish(receipt, result, 0, EventLog())
    restarted = MountedRuns(controller.runtime, Sessions())
    if confirmed:
        restarted._require_prior_clearance(SESSION)
    else:
        with pytest.raises(SessionError):
            restarted._require_prior_clearance(SESSION)

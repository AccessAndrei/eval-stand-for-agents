import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import ClientConnectionError, web

from contracts import ContractError
from contracts.mounted import validate_mounted
from services.gateway import mounted_runs
from services.gateway.clients import RemoteError
from services.gateway.mounted_runs import EventLog, MountedRuns
from services.gateway.runtime import Runtime
from services.gateway.store import RunStore

SESSION = "a" * 32
RUN = "b" * 32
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

    @asynccontextmanager
    async def locked(self, request):
        yield SimpleNamespace(
            session_id=SESSION,
            manager_handle="1" * 48,
            profile="mock",
            profile_snapshot=self.profile_snapshot,
            state="ready",
        )


class Service:
    url = "http://mock"

    def __init__(self, response=None):
        self.response = response
        self.calls = []

    async def request(self, method, endpoint, data=None, timeout=None):
        self.calls.append((method, endpoint))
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


def test_invalid_unicode_and_invalid_id_never_reserve_work(tmp_path: Path) -> None:
    service = runtime(tmp_path)

    async def invalid_json():
        return {"run_id": RUN, "timeout_s": 10, "prompt": chr(0xD800)}

    controller = MountedRuns(service, Sessions())
    with pytest.raises(UnicodeError):
        asyncio.run(controller.start(SimpleNamespace(json=invalid_json)))
    assert service.store.disk.used() == 0
    assert not list(controller.root.iterdir())
    with pytest.raises(ContractError):
        validate_mounted("id", RUN + "\n")


@pytest.mark.parametrize("legacy", [False, True])
def test_recovery_stores_one_interrupted_result_without_run_replay(
    tmp_path: Path,
    legacy: bool,
) -> None:
    controller = MountedRuns(runtime(tmp_path), Sessions())
    session = SimpleNamespace(
        session_id=SESSION,
        manager_handle="1" * 48,
        profile="mock",
        profile_snapshot=PROFILE,
    )
    controller._open(session, {"run_id": RUN}, "f" * 64)
    if legacy:
        path = controller.root / RUN / "receipt.json"
        saved = json.loads(path.read_text())
        del saved["profile_snapshot"]
        path.write_text(json.dumps(saved))
        controller.runtime.trace.release(SESSION, RUN)
    controller._save_cursor(controller._receipt(SESSION, RUN), 3)
    restarted = MountedRuns(controller.runtime, Sessions())
    asyncio.run(restarted.recover(web.Application()))
    first = restarted._receipt(SESSION, RUN)["result"]
    asyncio.run(restarted.recover(web.Application()))
    assert first == restarted._receipt(SESSION, RUN)["result"]
    assert first["execution_status"] == "interrupted"
    assert first["provider_snapshot"] == (None if legacy else PROFILE)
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
        return {"run_id": RUN, "prompt": "verify receipt crash", "timeout_s": 1}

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
        return {"run_id": RUN, "prompt": "test", "timeout_s": 1}

    rejected = asyncio.run(controller.start(SimpleNamespace(json=request)))
    assert rejected.status == 507
    assert not list(controller.root.iterdir())
    assert service.store.disk.used() == 0
    assert not (service.manager.calls or service.harness.calls or service.proxy.calls)


def test_proxy_outcome_cannot_replace_timeout(tmp_path: Path) -> None:
    identity = {"version": "v1", "session_id": SESSION, "run_id": RUN}
    proxy = Service(
        {**identity, "tokens": {"actual": None}, "error": "auth_error", "closed": True}
    )
    controller = MountedRuns(runtime(tmp_path, proxy), Sessions())
    result = {"execution_status": "timeout", "errors": []}
    asyncio.run(controller._close_proxy({**identity, "proxy_ref": "x"}, result))
    assert result["execution_status"] == "timeout"
    assert result["errors"][0]["code"] == "auth_error"
    assert result["proxy_closed"]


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
            "session_id": SESSION,
            "run_id": RUN,
            "collection_status": "complete",
            "writers_stopped": True,
            "execution_started": False,
            "errors": [],
        }

    service.manager.request = manager_request

    async def request() -> dict:
        return {"run_id": RUN, "prompt": "test", "timeout_s": 1}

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
        {"type": "result", "seq": 1, "result": result}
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
    service = runtime(tmp_path)
    service.manager.response = {
        **identity,
        "project_id": service.project_id,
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
        "events": [
            {
                "type": "commandExecution",
                "phase": "completed",
                "item_id": "a" * 64,
                "exit_code": 1,
                "command": "private-command",
            }
        ],
    }
    service.proxy.response = {
        **identity,
        "provider_snapshot": PROFILE,
        "model": "mock",
        "inference_token": "mock",
        "closed": True,
        "tokens": service.unknown_tokens({"provider_snapshot": PROFILE}, "not_started"),
    }
    controller = MountedRuns(service, Sessions())

    async def request() -> dict:
        return {"run_id": RUN, "prompt": "test", "timeout_s": 1}

    async def run() -> None:
        accepted = await controller.start(SimpleNamespace(json=request))
        assert accepted.status == 202
        validate_mounted("run_status", json.loads(accepted.body))
        await controller.active[SESSION][1]

    asyncio.run(run())
    status = controller._public(controller._receipt(SESSION, RUN))
    validate_mounted("run_status", status)
    result = status["result"]
    assert result["execution_status"] == execution_status
    assert result["collection_status"] == "incomplete"
    assert result["continuation_ready"] is False
    assert controller.unsafe_sessions[SESSION] == "mount_lost"
    error_codes = {error["code"] for error in result["errors"]}
    assert "workspace_mount_lost" in error_codes
    assert "transport_error" not in error_codes
    tool, terminal = controller.logs[(SESSION, RUN)].events
    assert tool["type"] == "tool"
    assert terminal == {"type": "result", "seq": 2, "result": result}
    entries = trace_records(service)
    assert [(entry["operation"], entry["outcome"]) for entry in entries] == [
        ("run_start", "started"),
        ("sandbox_reserve", "success"),
        ("harness_start", "success"),
        ("tool_command", "command_error"),
        ("sandbox_collect", "incomplete"),
        ("llm_usage", "unknown"),
        ("run_result", execution_status),
    ]
    tool_entry = entries[3]
    assert tool_entry["tool_id"] == "a" * 64
    assert tool_entry["duration_s"] is None
    assert "private-command" not in json.dumps(entries)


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
    service.manager.response = {}
    service.proxy.response = {
        **identity,
        "provider_snapshot": {**pinned, "api_key_env": "CHANGED_KEY_NAME"},
        "model": pinned["model"],
        "inference_token": "unused-token",
        "closed": True,
        "tokens": service.unknown_tokens({}, "not_started"),
    }
    controller = MountedRuns(service, sessions)

    async def request() -> dict:
        return {"run_id": RUN, "prompt": "test", "timeout_s": 1}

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
    with pytest.raises(web.HTTPConflict):
        controller._require_prior_clearance(SESSION)
    result = controller._result(receipt)
    result["continuation_ready"] = confirmed
    controller._finish(receipt, result, 0, EventLog())
    restarted = MountedRuns(controller.runtime, Sessions())
    if confirmed:
        restarted._require_prior_clearance(SESSION)
    else:
        with pytest.raises(web.HTTPConflict):
            restarted._require_prior_clearance(SESSION)

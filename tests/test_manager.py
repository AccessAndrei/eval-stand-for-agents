"""Контрактные проверки менеджера с фиктивным Docker, не доказательство изоляции."""

import asyncio
import json
from copy import deepcopy
from decimal import Decimal
from functools import wraps
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Coroutine, ParamSpec, TypeVar

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from services.common import http as common_http
from services.sandbox_manager import manager as manager_module
from services.sandbox_manager import server as manager_server
from services.sandbox_manager.docker import DockerError, DockerReply
from services.sandbox_manager.manager import Manager, ManagerError
from services.sandbox_manager.provenance import (
    CODEX_COMMIT,
    CODEX_VERSION,
    publish_provenance,
)
from services.sandbox_manager.server import MANAGER, create_app, health
from services.sandbox_manager.tunnel import _request, connection
from services.sandbox_manager.workspace_driver import WorkspaceDriver

P = ParamSpec("P")
R = TypeVar("R")


def run_async(function: Callable[P, Coroutine[Any, Any, R]]) -> Callable[P, R]:
    @wraps(function)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
        return asyncio.run(function(*args, **kwargs))

    return wrapped


class FakeDocker:
    def __init__(self) -> None:
        self.containers: dict[str, dict] = {}
        self.volumes: dict[str, dict] = {}
        self.calls: list[list[str]] = []
        self.failure: str | None = None
        self.mount_ready = True

    async def inspect(self, kind: str, name: str) -> dict | None:
        return deepcopy(
            (self.volumes if kind == "volume" else self.containers).get(name)
        )

    def container_name(self, identifier: str) -> str:
        if identifier in self.containers:
            return identifier
        return next(
            (
                name
                for name, info in self.containers.items()
                if info.get("Id") == identifier
            ),
            identifier,
        )

    def labels(self, args: list[str]) -> dict[str, str]:
        return dict(
            args[i + 1].split("=", 1)
            for i, value in enumerate(args)
            if value == "--label"
        )

    async def command(
        self, args: list[str], data: bytes = b"", **kwargs
    ) -> DockerReply:
        self.calls.append(args)
        if self.failure == args[0]:
            raise DockerError("injected")
        if args[:2] in (["container", "ls"], ["volume", "ls"]):
            resources = self.containers if args[0] == "container" else self.volumes
            return DockerReply("\n".join(resources).encode(), b"", 0)
        if args[:2] == ["volume", "create"]:
            self.volumes.setdefault(
                args[-1],
                {
                    "Name": args[-1],
                    "Labels": self.labels(args),
                    "Driver": args[args.index("--driver") + 1]
                    if "--driver" in args
                    else "local",
                    "Options": dict(
                        args[i + 1].split("=", 1)
                        for i, option in enumerate(args)
                        if option == "--opt"
                    ),
                },
            )
        elif args[:2] == ["volume", "rm"]:
            self.volumes.pop(args[-1], None)
        elif args[0] in {"create", "run"}:
            name = args[args.index("--name") + 1]
            if "--pid" in args:
                target = args[args.index("--pid") + 1].removeprefix("container:")
                if self.container_name(target) not in self.containers:
                    raise DockerError("sandbox_missing")
            mounts = []
            if "--mount" in args:
                mount = args[args.index("--mount") + 1]
                parts = dict(p.split("=", 1) for p in mount.split(",") if "=" in p)
                mounts = [
                    {
                        "Destination": parts["dst"],
                        "Type": parts["type"],
                        "Name": parts["src"],
                        "Driver": parts["volume-driver"],
                        "RW": "readonly" not in mount,
                    }
                ]
            self.containers[name] = {
                "Id": f"{len(self.calls):064x}",
                "Name": "/" + name,
                "Config": {"Labels": self.labels(args)},
                "Mounts": mounts,
            }
        elif args[0] == "rm":
            self.containers.pop(self.container_name(args[-1]), None)
        elif args[0] == "start":
            sandbox = self.containers[args[-1]]
            sandbox["State"] = {"Running": True, "Paused": False}
            for mount in sandbox["Mounts"]:
                self.volumes[mount["Name"]]["Status"] = {"Ready": self.mount_ready}
        elif args[0] in {"pause", "unpause"}:
            self.containers[self.container_name(args[-1])]["State"]["Paused"] = (
                args[0] == "pause"
            )
        return DockerReply(b"", b"", 0)


class FakeWorkspaceDriver(WorkspaceDriver):
    async def start(self) -> str:
        return self.name

    @property
    def name(self) -> str:
        return "workspace:test"

    async def stop(self) -> None:
        await self.docker.command(["plugin", "rm", self.name])


@pytest.fixture
def manager(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Manager:
    monkeypatch.setattr(manager_module, "WorkspaceDriver", FakeWorkspaceDriver)
    return Manager(
        tmp_path,
        "test",
        "sandbox:test",
        docker=FakeDocker(),
        ipc_volume="test-workspace-ipc",
    )


@pytest.fixture
def mounted_request() -> dict:
    return {
        "version": "v1",
        "project_id": "test",
        "session_id": "b" * 32,
        "workspace_ref": "a" * 32,
        "mode": "ro",
    }


@run_async
async def test_admission_http_versions_requests_replies_and_errors(
    manager: Manager, mounted_request: dict
) -> None:
    token = "management-test-token-not-secret-0000"
    headers = {"Authorization": f"Bearer {token}"}
    path = "/v1/environments/admit"
    async with TestClient(
        TestServer(create_app(manager, token, tunnel_port=None))
    ) as client:
        denied = await client.post(path, json=mounted_request)
        assert denied.status == 401
        assert await denied.json() == {"version": "v1", "error": "unauthorized"}
        malformed = await client.post(path, headers=headers, data="{")
        assert malformed.status == 400
        assert await malformed.json() == {"version": "v1", "error": "invalid_request"}
        invalid_charset = await client.post(
            path,
            headers={**headers, "Content-Type": "application/json; charset=unknown"},
            data=json.dumps(mounted_request).encode("utf-8"),
        )
        assert invalid_charset.status == 400
        assert await invalid_charset.json() == {
            "version": "v1",
            "error": "invalid_request",
        }
        missing_version = {
            key: value for key, value in mounted_request.items() if key != "version"
        }
        for body in (missing_version, {**mounted_request, "version": "v0"}):
            rejected = await client.post(path, headers=headers, json=body)
            assert rejected.status == 400
            assert await rejected.json() == {
                "version": "v1",
                "error": "invalid_workspace_request",
            }
        assert not manager._path(mounted_request["session_id"]).exists()
        returned = await client.delete(path, headers=headers, json=mounted_request)
        assert returned.status == 200
        assert await returned.json() == {"version": "v1", "status": "released"}
        admitted = await client.post(path, headers=headers, json=mounted_request)
        assert admitted.status == 200
        assert await admitted.json() == {"version": "v1", "status": "reserved"}


@run_async
async def test_admission_body_deadline_precedes_manager_operation(
    manager: Manager, mounted_request: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def stalled_body(request: web.Request) -> None:
        await asyncio.Event().wait()

    token = "management-test-token-not-secret-0000"
    monkeypatch.setattr(common_http, "REQUEST_BODY_TIMEOUT", 0.01)
    monkeypatch.setattr(web.Request, "json", stalled_body)
    async with TestClient(
        TestServer(create_app(manager, token, tunnel_port=None))
    ) as client:
        async with asyncio.timeout(1):
            response = await client.post(
                "/v1/environments/admit",
                headers={"Authorization": f"Bearer {token}"},
                json=mounted_request,
            )
        assert response.status == 408
        assert await response.json() == {
            "version": "v1",
            "error": "request_body_timeout",
        }
        assert not manager._path(mounted_request["session_id"]).exists()


@run_async
async def test_manager_starts_on_multicore_engine_and_cleans_before_waiting_for_connect(
    manager: Manager, mounted_request: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    listener_closed = asyncio.Event()
    command = manager.docker.command

    class Tunnel:
        def close(self) -> None:
            listener_closed.set()

        async def wait_closed(self) -> None:
            assert listener_closed.is_set()
            assert manager.closing
            assert not manager.docker.containers

    async def serve_tunnel(*args: object) -> Tunnel:
        return Tunnel()

    async def engine_command(args: list[str], **kwargs: Any) -> DockerReply:
        if args == ["info", "--format", "{{.NCPU}}"]:
            return DockerReply(b"8\n", b"", 0)
        return await command(args, **kwargs)

    apps: list[web.Application] = []
    monkeypatch.setattr(manager.docker, "command", engine_command)
    monkeypatch.setattr(manager_server, "serve_tunnel", serve_tunnel)
    monkeypatch.setattr(manager_server, "manager_from_environment", lambda: manager)
    monkeypatch.setattr(web, "run_app", lambda app, **_: apps.append(app))
    monkeypatch.setenv("MANAGER_TOKEN", "manager-token-for-finalizer")
    monkeypatch.delenv("RUNTIME_PROVENANCE_FILE", raising=False)
    manager_server.main()
    [app] = apps
    runner = web.AppRunner(app)
    await runner.setup()
    opened = await manager.provision_mounted(mounted_request)
    manager._path(opened["session_id"]).unlink()
    await runner.cleanup()

    assert manager._load(opened["session_id"])["cleanup_status"] == "success"


@pytest.mark.parametrize("mode", ["ro", "rw"])
@run_async
async def test_mounted_provision_and_release_keep_the_workspace_isolated(
    manager: Manager, mounted_request: dict, mode: str
) -> None:
    mounted_request = {**mounted_request, "mode": mode}
    opened = await manager.provision_mounted(mounted_request)
    assert opened["state"] == "ready"
    assert await manager.provision_mounted(mounted_request) == opened
    record = manager._load(opened["session_id"])
    assert record["workspace"]["workspace_ref"] == mounted_request["workspace_ref"]
    [create] = [call for call in manager.docker.calls if call[0] == "create"]
    assert create[create.index("--network") + 1] == "none"
    assert create[create.index("--cap-drop") + 1] == "ALL"
    assert not any(arg.startswith("/work:") for arg in create)
    [volume] = manager.docker.volumes.values()
    assert volume["Options"] == {
        "workspace_ref": mounted_request["workspace_ref"],
        "mode": mode,
    }
    assert volume["Driver"] == manager.workspace_driver.name
    readonly = ",readonly" if mode == "ro" else ""
    assert create[create.index("--mount") + 1] == (
        f"type=volume,src={volume['Name']},dst=/work,volume-nocopy{readonly},"
        f"volume-driver={manager.workspace_driver.name}"
    )
    request = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    released = await manager.release_mounted(request, opened["handle"])
    assert released["cleanup_status"] == "success"
    assert await manager.release_mounted(request, opened["handle"]) == released
    assert not manager.docker.volumes and not manager.docker.containers
    assert [
        call[0] for call in manager.docker.calls if call[0] in {"run", "exec"}
    ] == []
    remove = [call for call in manager.docker.calls if "rm" in call[:2]]
    assert [call[0] for call in remove] == ["rm", "volume"]


@run_async
async def test_mounted_journal_with_previous_version_still_reopens(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id = opened["session_id"]
    record = manager._load(session_id)
    manager._save({**record, "version": "v0"})
    assert await manager.lookup_mounted(session_id, "test") == opened


@pytest.mark.parametrize(
    ("configured", "slots", "nano_cpus"),
    [(False, 2, 120_000_000), (True, 4, 500_000_000), (True, 1, 1_000_000_000)],
)
@run_async
async def test_runtime_capacity_reaches_sandbox_and_manager_admission(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mounted_request: dict,
    configured: bool,
    slots: int,
    nano_cpus: int,
) -> None:
    monkeypatch.setenv("MANAGER_STATE", str(tmp_path))
    monkeypatch.setenv("PROJECT_ID", mounted_request["project_id"])
    monkeypatch.setenv("WORKSPACE_IPC_VOLUME", "test-workspace-ipc")
    monkeypatch.delenv("MOUNTED_SESSION_SLOTS", raising=False)
    monkeypatch.delenv("SANDBOX_NANO_CPUS", raising=False)
    if configured:
        monkeypatch.setenv("MOUNTED_SESSION_SLOTS", str(slots))
        monkeypatch.setenv("SANDBOX_NANO_CPUS", str(nano_cpus))
    docker = FakeDocker()
    monkeypatch.setattr(manager_module, "Docker", lambda: docker)
    monkeypatch.setattr(manager_module, "WorkspaceDriver", FakeWorkspaceDriver)
    manager = manager_server.manager_from_environment()
    requests = [
        {
            **mounted_request,
            "session_id": f"{slot:032x}",
            "workspace_ref": f"{slot + 9:032x}",
        }
        for slot in range(slots + 1)
    ]
    await asyncio.gather(*(manager.admit_mounted(request) for request in requests[:-1]))
    with pytest.raises(ManagerError, match="busy"):
        await manager.admit_mounted(requests[-1])
    ready = await manager.provision_mounted(requests[0])
    assert ready["state"] == "ready"
    [create] = [command for command in docker.calls if command[0] == "create"]
    assert Decimal(create[create.index("--cpus") + 1]) * 1_000_000_000 == nano_cpus
    assert create[create.index("--memory") + 1] == "320000000"
    assert create[create.index("--pids-limit") + 1] == "64"
    collector = manager.limits.collector_args()
    assert collector[collector.index("--cpus") + 1] == "0.10"
    await manager.shutdown()
    assert not docker.containers and not docker.volumes


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("MOUNTED_SESSION_SLOTS", "0"),
        ("MOUNTED_SESSION_SLOTS", "5"),
        ("MOUNTED_SESSION_SLOTS", "many"),
        ("SANDBOX_NANO_CPUS", "119990000"),
        ("SANDBOX_NANO_CPUS", "120000001"),
        ("SANDBOX_NANO_CPUS", "1010000000"),
        ("SANDBOX_NANO_CPUS", "0.5"),
    ],
)
def test_manager_refuses_invalid_capacity_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv("MANAGER_STATE", str(tmp_path / "manager"))
    monkeypatch.setenv("WORKSPACE_IPC_VOLUME", "test-workspace-ipc")
    monkeypatch.delenv("MOUNTED_SESSION_SLOTS", raising=False)
    monkeypatch.delenv("SANDBOX_NANO_CPUS", raising=False)
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        manager_server.manager_from_environment()
    assert not (tmp_path / "manager").exists()


@run_async
async def test_parallel_mounted_sessions_hold_slot_through_ssh_cleanup(
    manager: Manager, mounted_request: dict
) -> None:
    second = {**mounted_request, "session_id": "c" * 32, "workspace_ref": "d" * 32}
    third = {**mounted_request, "session_id": "e" * 32, "workspace_ref": "f" * 32}
    assert (
        await asyncio.gather(
            manager.admit_mounted(mounted_request), manager.admit_mounted(second)
        )
        == [{"version": "v1", "status": "reserved"}] * 2
    )
    assert manager.docker.calls == []
    opened, another = await asyncio.gather(
        manager.provision_mounted(mounted_request), manager.provision_mounted(second)
    )
    assert opened["state"] == another["state"] == "ready"
    assert opened["handle"] != another["handle"]
    assert {
        sandbox["Mounts"][0]["Name"] for sandbox in manager.docker.containers.values()
    } == set(manager.docker.volumes)
    assert {
        volume["Options"]["workspace_ref"] for volume in manager.docker.volumes.values()
    } == {mounted_request["workspace_ref"], second["workspace_ref"]}
    with pytest.raises(ManagerError, match="busy"):
        await manager.admit_mounted(third)
    assert not manager._path(third["session_id"]).exists()
    request = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    await manager.release_mounted(request, opened["handle"])
    assert len(manager.docker.volumes) == 1
    with pytest.raises(ManagerError, match="busy"):
        await manager.admit_mounted(third)
    assert await manager.return_mounted_admission(mounted_request) == {
        "version": "v1",
        "status": "released",
    }
    assert await manager.admit_mounted(third) == {
        "version": "v1",
        "status": "reserved",
    }
    assert (
        await manager.lookup_mounted(second["session_id"], second["project_id"])
        == another
    )


@run_async
async def test_storage_refusal_preserves_accepted_session_and_cleanup_reserve(
    manager: Manager, mounted_request: dict
) -> None:
    manager.capacity.minimum_free = 10**18
    with pytest.raises(ManagerError, match="storage_budget_exceeded"):
        await manager.admit_mounted(mounted_request)
    assert not manager._path(mounted_request["session_id"]).exists()
    assert not manager.docker.calls
    manager.capacity.minimum_free = 0
    await manager.admit_mounted(mounted_request)
    opened = await manager.provision_mounted(mounted_request)
    request = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    run = {**request, "run_id": "c" * 32, "timeout_s": 15}
    await manager.reserve_mounted_run(run, opened["handle"])
    manager.capacity.minimum_free = 10**18
    assert await manager.admit_mounted(mounted_request) == {
        "version": "v1",
        "status": "reserved",
    }
    status = await manager.reserve_mounted_run(run, opened["handle"])
    assert status["run_id"] == run["run_id"]
    released = await manager.release_mounted(request, opened["handle"])
    assert released["cleanup_status"] == "success"
    assert await manager.return_mounted_admission(mounted_request) == {
        "version": "v1",
        "status": "released",
    }
    assert not list(manager.capacity.storage.root.glob("*.reserve"))
    assert manager._path(opened["session_id"]).exists()
    assert not manager.docker.containers and not manager.docker.volumes


@pytest.mark.parametrize("timed_out", [False, True])
@run_async
async def test_mounted_turn_is_bound_once_and_collects_only_metadata(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
    timed_out: bool,
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    control = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    assert await manager.lookup_mounted(control["session_id"], "test") == opened
    with pytest.raises(ManagerError, match="foreign_project"):
        await manager.lookup_mounted(control["session_id"], "other")
    calls = []
    processes = []

    async def spawn(args: list[str]) -> Any:
        calls.append(args)
        # Менеджер пишет журнал до принятия Docker первого вызова исполнителя.
        assert manager._load(control["session_id"])["execution_started"]
        process = SimpleNamespace(stdout=asyncio.StreamReader())
        process.stdout.feed_data(bytes.fromhex(args[-2]) + b"native-output")
        processes.append(process)
        return process

    async def stop(owned_process: Any, *, timeout: float) -> bool:
        assert owned_process in processes and timeout == 3
        calls.append("stopped")
        return True

    monkeypatch.setattr(manager.docker, "spawn", spawn, raising=False)
    monkeypatch.setattr(manager_module, "stop_group", stop)
    request = {**control, "run_id": "c" * 32}
    reserve = {**request, "timeout_s": 25}
    handle = control["handle"]
    first = await manager.reserve_mounted_run(reserve, handle)
    assert first["run_id"] == request["run_id"]
    assert await manager.reserve_mounted_run(reserve, handle) == first
    with pytest.raises(ManagerError, match="workspace_run_conflict"):
        await manager.reserve_mounted_run({**reserve, "timeout_s": 26}, handle)
    with pytest.raises(ManagerError, match="invalid_workspace_request"):
        await manager.reserve_mounted_run({**reserve, "timeout_s": 601}, handle)

    reader = asyncio.StreamReader()
    reader.feed_data(
        (
            f"CONNECT /v1/environments/{handle} HTTP/1.1\r\n"
            f"Authorization: Bearer {'t' * 32}\r\nX-Project-ID: test\r\n"
            f"X-Session-ID: {control['session_id']}\r\nX-Run-ID: {request['run_id']}\r\n\r\n"
        ).encode()
    )
    connection = await _request(reader, "t" * 32)
    with pytest.raises(ManagerError, match="unknown_workspace_run"):
        await manager.connect_mounted(handle, "d" * 32, "test", control["session_id"])
    link_a = await manager.connect_mounted(*connection)
    assert link_a.process is processes[0] and link_a.timeout_s == 25
    assert await link_a.process.stdout.readexactly(13) == b"native-output"
    assert calls[0][-3] == manager_module.MOUNTED_EXEC_WRAPPER
    assert calls[0][-1] == "/usr/local/bin/codex"
    sandbox_id = manager._load(control["session_id"])["mounted_sandbox_id"]
    workdir = calls[0].index("--workdir")
    assert calls[0][workdir + 1 : workdir + 3] == ["/work", sandbox_id]
    with pytest.raises(ManagerError, match="execution_cannot_replay"):
        await manager.connect_mounted(*connection)
    if timed_out:
        await manager.mounted_transport_failure(link_a, timed_out=True)
    collect = asyncio.create_task(manager.collect_mounted_run(request, handle))
    async with asyncio.timeout(1):
        await link_a.stop_requested.wait()
        request_b = {**request, "run_id": "d" * 32}
        with pytest.raises(ManagerError, match="busy"):
            await manager.reserve_mounted_run({**request_b, "timeout_s": 25}, handle)
        await manager.close_mounted_executor(link_a)
        result = await collect
    assert result == {
        "version": "v1",
        "project_id": "test",
        "session_id": control["session_id"],
        "run_id": request["run_id"],
        "collection_status": "complete",
        "writers_stopped": True,
        "execution_started": True,
        "errors": (
            [
                {
                    "stage": "execution",
                    "code": "timeout",
                    "message": "Истёк срок канала exec-server",
                }
            ]
            if timed_out
            else []
        ),
    }
    assert calls[1:] == ["stopped"]
    barrier = [
        call for call in manager.docker.calls if call[0] in {"run", "pause", "unpause"}
    ]
    assert [call[-1] if call[0] == "run" else call[0] for call in barrier] == [
        "pause",
        "kill_frozen",
        "unpause",
        "verify_quiescent",
    ]
    assert [call[call.index("--pid") + 1] for call in barrier if call[0] == "run"] == [
        f"container:{sandbox_id}",
        f"container:{sandbox_id}",
    ]
    old_status = await manager.reserve_mounted_run(reserve, handle)
    old_sandbox = manager._load(control["session_id"])["mounted_sandbox_id"]
    old_volumes = set(manager.docker.volumes)
    second = await manager.reserve_mounted_run({**request_b, "timeout_s": 25}, handle)
    assert second["run_id"] == request_b["run_id"] and second["errors"] == []
    link_b = await manager.connect_mounted(
        handle, request_b["run_id"], "test", control["session_id"]
    )
    with pytest.raises(ManagerError, match="unknown_workspace_run"):
        await manager.connect_mounted(*connection)
    await manager.mounted_transport_failure(link_a, timed_out=True)
    await manager.close_mounted_executor(link_a)
    assert await manager.collect_mounted_run(request, handle) == result
    assert await manager.reserve_mounted_run(reserve, handle) == old_status
    assert not link_b.stop_requested.is_set() and not link_b.drained.is_set()
    assert (await manager.lookup_mounted(control["session_id"], "test"))["errors"] == []
    assert old_sandbox == manager._load(control["session_id"])["mounted_sandbox_id"]
    assert old_volumes == set(manager.docker.volumes)
    await manager.close_mounted_executor(link_b)
    assert (await manager.collect_mounted_run(request_b, handle))["writers_stopped"]
    assert (await manager.release_mounted(control, handle))["state"] == "released"
    assert await manager.collect_mounted_run(request, handle) == result
    restarted = Manager(
        manager.root,
        "test",
        manager.image,
        docker=manager.docker,
        ipc_volume="test-workspace-ipc",
    )
    assert await restarted.collect_mounted_run(request, handle) == result
    assert await restarted.reserve_mounted_run(reserve, handle) == old_status


@run_async
async def test_mounted_lookup_reports_lost_mount_without_changing_resources(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    path = manager._path(opened["session_id"])
    before = path.read_bytes()
    [volume] = manager.docker.volumes.values()
    volume["Status"]["Ready"] = False
    status = await manager.lookup_mounted(opened["session_id"], "test")
    assert status["state"] == "failed" and status["handle"] == opened["handle"]
    assert status["errors"][-1]["code"] == "workspace_mount_lost"
    assert path.read_bytes() == before
    assert manager.docker.containers


@run_async
async def test_cancel_before_executor_admission_can_release_turn_without_new_exec(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    handle = opened["handle"]
    control = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    a, b = {**control, "run_id": "c" * 32}, {**control, "run_id": "d" * 32}
    await manager.reserve_mounted_run({**a, "timeout_s": 10}, handle)
    result = await manager.collect_mounted_run(a, handle)
    assert result["writers_stopped"] and not result["execution_started"]
    assert not {"exec", "pause", "unpause"}.intersection(
        call[0] for call in manager.docker.calls
    )
    assert (await manager.reserve_mounted_run({**b, "timeout_s": 10}, handle))[
        "run_id"
    ] == b["run_id"]
    with pytest.raises(ManagerError, match="unknown_workspace_run"):
        await manager.connect_mounted(
            handle, a["run_id"], "test", control["session_id"]
        )


@run_async
async def test_collect_does_not_block_another_sessions_connect(
    manager: Manager, mounted_request: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = await manager.provision_mounted(mounted_request)
    second = await manager.provision_mounted(
        {**mounted_request, "session_id": "c" * 32, "workspace_ref": "d" * 32}
    )
    run_id = "f" * 32

    def control(environment: dict) -> dict:
        return {
            **{
                key: environment[key]
                for key in ("version", "project_id", "session_id", "handle")
            },
            "run_id": run_id,
        }

    async def spawn(args: list[str]) -> Any:
        process = SimpleNamespace(stdout=asyncio.StreamReader())
        process.stdout.feed_data(bytes.fromhex(args[-2]))
        return process

    async def stop(_process: Any, *, timeout: float) -> bool:
        return True

    collector_started = asyncio.Event()
    collector_can_finish = asyncio.Event()
    writer_control = manager._writer_control

    async def wait_on_first(record: dict, sandbox_id: str, action: str) -> None:
        if record["run_id"] == first["session_id"] and action == "kill_frozen":
            collector_started.set()
            await collector_can_finish.wait()
        await writer_control(record, sandbox_id, action)

    monkeypatch.setattr(manager.docker, "spawn", spawn, raising=False)
    monkeypatch.setattr(manager_module, "stop_group", stop)
    monkeypatch.setattr(manager, "_writer_control", wait_on_first)
    for environment in (first, second):
        await manager.reserve_mounted_run(
            {**control(environment), "timeout_s": 25}, environment["handle"]
        )
    first_link = await manager.connect_mounted(
        first["handle"], run_id, "test", first["session_id"]
    )
    await manager.close_mounted_executor(first_link)
    collect = asyncio.create_task(
        manager.collect_mounted_run(control(first), first["handle"])
    )
    try:
        async with asyncio.timeout(2):
            await collector_started.wait()
            second_link = await manager.connect_mounted(
                second["handle"], run_id, "test", second["session_id"]
            )
            assert second_link.entered.is_set() and not collect.done()
    finally:
        collector_can_finish.set()
        result = await collect
    assert result["writers_stopped"]
    await manager.shutdown()
    assert not manager.mounted_executors
    assert not manager.docker.containers and not manager.docker.volumes


@pytest.mark.parametrize(
    "closure", ["manager_stop", "broken_pipe", "client_eof", "both_eof", "executor_eof"]
)
@run_async
async def test_collect_drains_connected_executor_before_freezing(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    closure: str,
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id, handle = opened["session_id"], opened["handle"]
    run_id, token = "c" * 32, "t" * 32
    control = {
        **{
            key: opened[key]
            for key in ("version", "project_id", "session_id", "handle")
        },
        "run_id": run_id,
    }
    await manager.reserve_mounted_run({**control, "timeout_s": 10}, handle)

    class Sink:
        def __init__(self, fail_on_write: bool = False) -> None:
            self.connected = asyncio.Event()
            self.closed = asyncio.Event()
            self.eof = asyncio.Event()
            self.fail_on_write = fail_on_write

        def write(self, chunk: bytes) -> None:
            if self.fail_on_write:
                raise BrokenPipeError("private pipe details")
            if chunk.startswith(b"HTTP/1.1 200 "):
                self.connected.set()

        async def drain(self) -> None:
            return None

        def can_write_eof(self) -> bool:
            return True

        def write_eof(self) -> None:
            self.eof.set()

        def close(self) -> None:
            self.closed.set()

        async def wait_closed(self) -> None:
            await self.closed.wait()

    finished = asyncio.Event()
    process = SimpleNamespace(
        stdin=Sink(fail_on_write=closure == "broken_pipe"),
        stdout=asyncio.StreamReader(),
        stderr=asyncio.StreamReader(),
        returncode=None,
    )

    async def wait() -> int:
        await finished.wait()
        return 0

    async def spawn(args: list[str]) -> Any:
        process.stdout.feed_data(bytes.fromhex(args[-2]))
        return process

    writer = Sink()

    async def stop(old: Any, *, timeout: float) -> bool:
        assert old is process and writer.closed.is_set() and timeout == 3
        finished.set()
        return True

    process.wait = wait
    monkeypatch.setattr(manager.docker, "spawn", spawn, raising=False)
    monkeypatch.setattr(manager_module, "stop_group", stop)
    reader = asyncio.StreamReader()
    reader.feed_data(
        (
            f"CONNECT /v1/environments/{handle} HTTP/1.1\r\n"
            f"Authorization: Bearer {token}\r\nX-Project-ID: test\r\n"
            f"X-Session-ID: {session_id}\r\nX-Run-ID: {run_id}\r\n\r\n"
        ).encode()
    )
    tunnel = asyncio.create_task(connection(reader, writer, manager, token))
    async with asyncio.timeout(2):
        await writer.connected.wait()
        if closure == "broken_pipe":
            reader.feed_data(b"request bytes after CONNECT")
            await tunnel
        elif closure in {"client_eof", "both_eof", "executor_eof"}:
            if closure == "client_eof":
                reader.feed_eof()
                await process.stdin.eof.wait()
            process.returncode = 0
            process.stdout.feed_eof()
            process.stderr.feed_eof()
            finished.set()
            if closure == "executor_eof":
                await writer.eof.wait()
                # Фиксируем обрыв, пока клиент ещё держит свой вход открытым.
                status = await manager.lookup_mounted(session_id, "test")
                assert [error["code"] for error in status["errors"]] == [
                    "transport_error"
                ]
            if closure != "client_eof":
                reader.feed_eof()
            await tunnel
        result = await manager.collect_mounted_run(control, handle)
        await tunnel
    assert result["writers_stopped"]
    if closure == "broken_pipe":
        assert [error["code"] for error in result["errors"]] == ["transport_error"]
        assert "direction=client_to_docker operation=write" in caplog.text
        assert "error_type=BrokenPipeError returncode=None" in caplog.text
        assert "private pipe details" not in caplog.text
    elif closure == "executor_eof":
        assert [error["code"] for error in result["errors"]] == ["transport_error"]
        assert (
            "exec_server_unexpected_eof" in caplog.text
            and "returncode=0" in caplog.text
        )
    else:
        assert result["errors"] == []
        assert "exec_server_unexpected_eof" not in caplog.text
        assert "exec_server_bridge_failed" not in caplog.text
    assert writer.closed.is_set() and not manager.mounted_executors


@pytest.mark.parametrize("operation", ["reserve", "connect"])
@run_async
async def test_new_execution_refuses_a_peer_storage_failure_during_readiness_check(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id, handle, run_id = opened["session_id"], opened["handle"], "c" * 32
    control = {
        **{
            key: opened[key]
            for key in ("version", "project_id", "session_id", "handle")
        },
        "run_id": run_id,
        "timeout_s": 25,
    }
    if operation == "connect":
        await manager.reserve_mounted_run(control, handle)
    ready = manager._ready_sandbox_id

    async def peer_storage_failure(record: dict) -> str | None:
        sandbox_id = await ready(record)
        manager.persistence_failed = True
        return sandbox_id

    monkeypatch.setattr(manager, "_ready_sandbox_id", peer_storage_failure)
    before = manager._load(session_id)
    with pytest.raises(ManagerError, match="storage_budget_exceeded"):
        if operation == "reserve":
            await manager.reserve_mounted_run(control, handle)
        else:
            await manager.connect_mounted(handle, run_id, "test", session_id)
    assert manager._load(session_id) == before


@run_async
async def test_mounted_connect_is_fenced_if_stop_intent_cannot_be_persisted(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id, handle, run_id = opened["session_id"], opened["handle"], "c" * 32
    control = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    await manager.reserve_mounted_run(
        {**control, "run_id": run_id, "timeout_s": 25}, handle
    )

    def write_failure(*_: Any) -> None:
        raise OSError("injected journal failure")

    record = manager._load(session_id)
    record["state"] = "quiescing"
    with monkeypatch.context() as patch:
        patch.setattr(manager.capacity, "save", write_failure)
        with pytest.raises(OSError):
            manager._save(record)
    assert manager._load(session_id)["state"] == "ready"
    with pytest.raises(ManagerError, match="storage_budget_exceeded"):
        await manager.connect_mounted(handle, run_id, "test", session_id)
    assert not manager.mounted_executors


@pytest.mark.parametrize("failure", ["marker", "kill_frozen", "verify_quiescent"])
@run_async
async def test_unconfirmed_mounted_stop_closes_session_and_refuses_new_turn(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id, handle = opened["session_id"], opened["handle"]
    control = {
        **{
            key: opened[key]
            for key in ("version", "project_id", "session_id", "handle")
        },
        "run_id": "c" * 32,
    }
    await manager.reserve_mounted_run({**control, "timeout_s": 25}, handle)
    command = manager.docker.command
    failed_actions = []

    async def injected(args: list[str], **kwargs: Any) -> DockerReply:
        if args[0] == "run" and args[-1] == failure:
            failed_actions.append(args[-1])
            raise DockerError("injected phase failure")
        return await command(args, **kwargs)

    async def spawn(args: list[str]) -> Any:
        process = SimpleNamespace(stdout=asyncio.StreamReader())
        marker = bytes.fromhex(args[-2])
        process.stdout.feed_data(b"x" * len(marker) if failure == "marker" else marker)
        return process

    async def stop(owned_process: Any, *, timeout: float) -> bool:
        assert owned_process.stdout is not None and timeout == 3
        return True

    monkeypatch.setattr(manager.docker, "spawn", spawn, raising=False)
    monkeypatch.setattr(manager.docker, "command", injected)
    monkeypatch.setattr(manager_module, "stop_group", stop)
    connect = (handle, control["run_id"], "test", session_id)
    if failure == "marker":
        with pytest.raises(ManagerError, match="executor_entry_unconfirmed"):
            await manager.connect_mounted(*connect)
    else:
        link = await manager.connect_mounted(*connect)
        await manager.close_mounted_executor(link)

    result = await manager.collect_mounted_run(control, handle)
    assert result["collection_status"] == "incomplete" and not result["writers_stopped"]
    assert result["errors"][-1]["code"] == "writers_unconfirmed"
    assert not manager.docker.containers and not manager.docker.volumes
    assert not manager.mounted_executors
    if failure != "marker":
        assert failed_actions == [failure]
        assert any(call[0] == "unpause" for call in manager.docker.calls)
    else:
        assert not any(call[0] == "pause" for call in manager.docker.calls)
    with pytest.raises(ManagerError, match="execution_cannot_replay"):
        await manager.reserve_mounted_run(
            {**control, "run_id": "d" * 32, "timeout_s": 25}, handle
        )
    assert await manager.collect_mounted_run(control, handle) == result


@run_async
async def test_quiesce_refuses_a_replacement_after_pause_confirmation(
    manager: Manager, mounted_request: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    record = manager._load(opened["session_id"])
    sandbox_id = record["mounted_sandbox_id"]
    inspect = manager.docker.inspect

    async def replace_after_pause(kind: str, name: str) -> dict | None:
        info = await inspect(kind, name)
        if (
            kind == "container"
            and info
            and info["Id"] == sandbox_id
            and info["State"]["Paused"]
        ):
            replacement = manager.docker.containers[name]
            replacement["Id"] = "f" * 64
            replacement["State"]["Paused"] = False
        return info

    monkeypatch.setattr(manager.docker, "inspect", replace_after_pause)
    with pytest.raises(DockerError, match="sandbox_missing"):
        await manager._quiesce_mounted(record)

    [collector] = [call for call in manager.docker.calls if call[0] == "run"]
    assert collector[collector.index("--pid") + 1] == f"container:{sandbox_id}"
    assert not any(call[0] == "unpause" for call in manager.docker.calls)


@run_async
async def test_lost_provision_release_fences_delayed_post(
    manager: Manager, mounted_request: dict
) -> None:
    session_id = mounted_request["session_id"]
    with pytest.raises(ManagerError) as missing:
        await manager.lookup_mounted(session_id, "test")
    assert missing.value.http_status == 404
    fenced = await manager.fence_mounted_release(mounted_request, session_id)
    assert fenced["state"] == "released" and fenced["cleanup_status"] == "success"
    assert await manager.provision_mounted(mounted_request) == fenced
    assert await manager.fence_mounted_release(mounted_request, session_id) == fenced
    with pytest.raises(ManagerError, match="run_conflict"):
        await manager.fence_mounted_release(
            {**mounted_request, "mode": "rw"}, session_id
        )
    assert manager.docker.calls == []

    later = {**mounted_request, "session_id": "e" * 32}
    assert (await manager.provision_mounted(later))["state"] == "ready"
    released = await manager.fence_mounted_release(later, later["session_id"])
    assert released["state"] == "released" and released["cleanup_status"] == "success"
    assert not manager.docker.volumes and not manager.docker.containers
    assert await manager.provision_mounted(later) == released


@pytest.mark.parametrize("kind", ["container", "volume"])
@run_async
async def test_release_fence_does_not_claim_unrecorded_resource(
    manager: Manager, mounted_request: dict, kind: str
) -> None:
    session_id = mounted_request["session_id"]
    name = manager_module.resource_name(manager.project, session_id)
    if kind == "volume":
        name = manager_module.docker_name(name, "workspace")
    resources = (
        manager.docker.volumes if kind == "volume" else manager.docker.containers
    )
    resources[name] = {"Id": "foreign"}
    with pytest.raises(ManagerError, match="workspace_cleanup_unconfirmed"):
        await manager.fence_mounted_release(mounted_request, session_id)
    assert resources[name]["Id"] == "foreign"
    assert not manager._path(session_id).exists()
    assert manager.docker.calls == []


@pytest.mark.parametrize("start_fails", [False, True])
@run_async
async def test_mounted_mount_failure_is_recoverable_without_file_copy(
    manager: Manager,
    mounted_request: dict,
    start_fails: bool,
) -> None:
    manager.docker.mount_ready = False
    manager.docker.failure = "start" if start_fails else None
    with pytest.raises(ManagerError, match="provision_failed"):
        await manager.provision_mounted(mounted_request)
    failed = await manager.provision_mounted(mounted_request)
    assert failed["state"] == "failed"
    assert failed["cleanup_status"] == "success"
    manager.docker.failure = None
    assert not manager.docker.volumes and not manager.docker.containers
    assert len([call for call in manager.docker.calls if call[0] == "start"]) == 1


@run_async
async def test_lost_mount_is_not_replayed_and_an_orphan_is_removed(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    [volume] = manager.docker.volumes.values()
    volume["Status"]["Ready"] = False
    lost = await manager.provision_mounted(mounted_request)
    assert lost["handle"] == opened["handle"]
    assert lost["state"] == "failed" and lost["cleanup_status"] == "success"
    assert lost["errors"][0]["code"] == "workspace_mount_lost"
    assert len([call for call in manager.docker.calls if call[0] == "start"]) == 1
    next_request = {**mounted_request, "session_id": "f" * 32}
    await manager.provision_mounted(next_request)
    manager._path(next_request["session_id"]).unlink()
    await manager.recover()
    assert manager._load(next_request["session_id"])["cleanup_status"] == "success"
    assert not manager.docker.volumes and not manager.docker.containers


@run_async
async def test_unconfirmed_mounted_cleanup_blocks_readiness(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    request = {
        key: opened[key] for key in ("version", "project_id", "session_id", "handle")
    }
    manager.docker.failure = "rm"
    assert (await manager.release_mounted(request, opened["handle"]))[
        "cleanup_status"
    ] == "failed"
    with pytest.raises(ManagerError, match="cleanup_failed") as error:
        await health(SimpleNamespace(app={MANAGER: manager}))
    assert error.value.http_status == 503
    with pytest.raises(ManagerError, match="cleanup_failed") as error:
        await manager.shutdown()
    assert error.value.http_status == 503
    assert manager.docker.containers
    manager.docker.failure = None
    assert (await manager.release_mounted(request, opened["handle"]))[
        "cleanup_status"
    ] == "success"
    assert not manager.unclean_workspaces


@run_async
async def test_shutdown_removes_workspace_volume_before_plugin(
    manager: Manager, mounted_request: dict
) -> None:
    await manager.admit_mounted(mounted_request)
    await manager.provision_mounted(mounted_request)
    [volume] = manager.docker.volumes
    await manager.shutdown()
    assert not manager.docker.containers and not manager.docker.volumes
    removals = [call[:2] for call in manager.docker.calls if "rm" in call[:2]]
    assert removals == [["rm", "-f"], ["volume", "rm"], ["plugin", "rm"]]
    assert ["volume", "rm", volume] in manager.docker.calls
    with pytest.raises(ManagerError, match="manager_stopping"):
        await manager.admit_mounted(mounted_request)


@run_async
async def test_failed_volume_removal_does_not_block_independent_cleanup(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await manager.admit_mounted(mounted_request)
    other_request = {
        **mounted_request,
        "session_id": "c" * 32,
        "workspace_ref": "d" * 32,
    }
    await manager.admit_mounted(other_request)
    await manager.provision_mounted(mounted_request)
    [volume] = manager.docker.volumes
    other = await manager.provision_mounted(other_request)
    command = manager.docker.command

    async def volume_in_use(args: list[str], **kwargs: Any) -> DockerReply:
        if args == ["volume", "rm", volume]:
            raise DockerError("volume_in_use")
        return await command(args, **kwargs)

    monkeypatch.setattr(manager.docker, "command", volume_in_use)
    with pytest.raises(ManagerError, match="cleanup_failed"):
        await manager.shutdown()

    assert set(manager.docker.volumes) == {volume}
    assert manager._load(other["session_id"])["cleanup_status"] == "success"
    assert not any(call[0] == "plugin" for call in manager.docker.calls)


@run_async
async def test_shutdown_refuses_invalid_terminal_workspace_binding(
    manager: Manager, mounted_request: dict
) -> None:
    await manager.admit_mounted(mounted_request)
    record = manager._load(mounted_request["session_id"])
    record.update(state="released", cleanup_status="success", workspace={})
    manager._save(record)

    with pytest.raises(ManagerError, match="workspace_cleanup_unconfirmed"):
        await manager.shutdown()

    assert not any(call[0] == "plugin" for call in manager.docker.calls)


@run_async
async def test_provenance_uses_confirmed_pinned_source_image(tmp_path: Path) -> None:
    docker = FakeDocker()
    digest = "sha256:" + "f" * 64
    docker.containers["codex"] = {
        "Id": digest,
        "Os": "linux",
        "Architecture": "arm64",
        "Config": {
            "Labels": {
                "org.opencontainers.image.revision": CODEX_COMMIT,
                "org.eval-stand.codex-origin": "source_build",
                "org.eval-stand.codex-version": CODEX_VERSION,
            }
        },
    }
    path = tmp_path / "provenance.json"
    await publish_provenance(docker, "codex", path)
    assert json.loads(path.read_text())["image_digest"] == digest
    assert path.stat().st_mode & 0o777 == 0o644
    docker.containers["codex"]["Config"]["Labels"].clear()
    with pytest.raises(DockerError, match="codex_source_image_mismatch"):
        await publish_provenance(docker, "codex", path)


@pytest.mark.parametrize("operation", ["shutdown", "recover"])
@run_async
async def test_enospc_in_reserved_journal_never_prevents_active_cleanup(
    manager: Manager,
    mounted_request: dict,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    opened = await manager.provision_mounted(mounted_request)

    def disk_full(reserve: Path, path: Path, value: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(manager.capacity.storage, "write_reserved", disk_full)
    if operation == "shutdown":
        with pytest.raises(ManagerError, match="cleanup_failed"):
            await manager.shutdown()
    else:
        await manager.recover()
    assert not manager.docker.containers and not manager.docker.volumes
    assert manager.persistence_failed
    assert manager._load(opened["session_id"])["cleanup_status"] == "not_started"


@pytest.mark.parametrize("operation", ["shutdown", "recover"])
@pytest.mark.parametrize("sandbox_exists", [False, True])
@run_async
async def test_orphan_cleanup_without_journal_preserves_foreign_resources(
    manager: Manager,
    mounted_request: dict,
    operation: str,
    sandbox_exists: bool,
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    manager._path(opened["session_id"]).unlink()
    if not sandbox_exists:
        manager.docker.containers.clear()
    manager.docker.containers["foreign"] = {"Config": {"Labels": {}}}
    manager.docker.volumes["foreign"] = {"Labels": {}}
    await getattr(manager, operation)()
    assert set(manager.docker.containers) == {"foreign"}
    assert set(manager.docker.volumes) == {"foreign"}
    result = await manager.lookup_mounted(opened["session_id"], "test")
    assert result["handle"] == opened["handle"]
    assert result["cleanup_status"] == "success"


@run_async
async def test_shutdown_preserves_conflict_and_releases_independent_session(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    record = manager._load(opened["session_id"])
    other = await manager.provision_mounted(
        {**mounted_request, "session_id": "c" * 32, "workspace_ref": "d" * 32}
    )
    manager._save({**record, "state": "released", "cleanup_status": "success"})
    journal = manager._path(opened["session_id"])
    previous = journal.read_bytes()

    with pytest.raises(ManagerError, match="workspace_cleanup_unconfirmed"):
        await manager.shutdown()

    assert journal.read_bytes() == previous
    assert set(manager.docker.containers) == {record["name"]}
    assert manager._load(other["session_id"])["cleanup_status"] == "success"


@run_async
async def test_shutdown_preserves_unreadable_journal_and_releases_independent_session(
    manager: Manager, mounted_request: dict
) -> None:
    other_request = {
        **mounted_request,
        "session_id": "c" * 32,
        "workspace_ref": "d" * 32,
    }
    await manager.admit_mounted(mounted_request)
    await manager.admit_mounted(other_request)
    opened = await manager.provision_mounted(mounted_request)
    other = await manager.provision_mounted(other_request)
    record = manager._load(opened["session_id"])
    journal = manager._path(opened["session_id"])
    journal.write_bytes(b"{")

    with pytest.raises(ManagerError, match="cleanup_failed") as error:
        await manager.shutdown()

    assert error.value.http_status == 503
    assert journal.read_bytes() == b"{"
    assert set(manager.docker.containers) == {record["name"]}
    assert set(manager.docker.volumes) == {
        manager_module.docker_name(record["name"], "workspace")
    }
    assert manager._load(other["session_id"])["cleanup_status"] == "success"


@run_async
async def test_shutdown_preserves_volume_with_conflicting_binding(
    manager: Manager, mounted_request: dict
) -> None:
    await manager.admit_mounted(mounted_request)
    opened = await manager.provision_mounted(mounted_request)
    record = manager._load(opened["session_id"])
    other_request = {
        **mounted_request,
        "session_id": "c" * 32,
        "workspace_ref": "d" * 32,
    }
    await manager.admit_mounted(other_request)
    other = await manager.provision_mounted(other_request)
    journal = manager._path(opened["session_id"])
    record["workspace"]["workspace_ref"] = other_request["workspace_ref"]
    manager._save(record)
    previous = journal.read_bytes()

    with pytest.raises(ManagerError, match="orphan_handle_conflict"):
        await manager.shutdown()

    assert journal.read_bytes() == previous
    assert set(manager.docker.containers) == {record["name"]}
    assert set(manager.docker.volumes) == {
        manager_module.docker_name(record["name"], "workspace")
    }
    assert manager._load(other["session_id"])["cleanup_status"] == "success"


@run_async
async def test_recovery_does_not_confirm_snapshot_cleanup(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id = opened["session_id"]
    record = manager._load(session_id)
    record.pop("workspace")
    manager._save(record)
    manager.docker.containers[record["name"]]["Config"]["Labels"] = manager._labels(
        record, "sandbox"
    )
    journal = manager._path(session_id)
    previous = journal.read_bytes()

    with pytest.raises(ManagerError, match="workspace_cleanup_unconfirmed"):
        await manager.recover()

    assert journal.read_bytes() == previous
    assert set(manager.docker.containers) == {record["name"]}


@run_async
async def test_recover_orphan_collector_without_sandbox(
    manager: Manager, mounted_request: dict
) -> None:
    opened = await manager.provision_mounted(mounted_request)
    session_id = opened["session_id"]
    record = manager._load(session_id)
    collector = manager_module.docker_name(record["name"], "collector")
    other_id = "f" * 32
    other_sandbox = manager_module.resource_name(manager.project, other_id)
    other_collector = manager_module.docker_name(other_sandbox, "collector")
    other_labels = manager._labels({**record, "run_id": other_id}, "collector")
    other_labels[f"{manager_module.PREFIX}.owner"] = "foreign"
    unbound_id = "e" * 32
    unbound_record = {**record, "run_id": unbound_id}
    unbound_record.pop("workspace")
    unbound_sandbox = manager_module.resource_name(manager.project, unbound_id)
    manager.docker.containers = {
        collector: {
            "Id": "owned-collector-id",
            "Config": {"Labels": manager._labels(record, "collector")},
        },
        other_collector: {
            "Id": "foreign-collector-id",
            "Config": {"Labels": other_labels},
        },
        unbound_sandbox: {
            "Id": "unbound-sandbox-id",
            "Config": {"Labels": manager._labels(unbound_record, "sandbox")},
        },
    }
    manager._path(session_id).unlink()

    await manager.recover()

    assert set(manager.docker.containers) == {other_collector, unbound_sandbox}
    assert manager._load(session_id)["cleanup_status"] == "success"
    assert not manager._path(other_id).exists()
    assert not manager._path(unbound_id).exists()

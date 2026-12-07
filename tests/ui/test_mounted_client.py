"""Headless-клиент против mock Gateway, включая сохранение SSH-идентичности."""

import asyncio
import json
import os
import tempfile
from pathlib import Path
from typing import Any

import asyncssh
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from asyncssh.packet import Byte, SSHPacket, String, UInt32, UInt64
from asyncssh.sftp import (
    FX_OK,
    FXP_CLOSE,
    FXP_DATA,
    FXP_HANDLE,
    FXP_INIT,
    FXP_OPEN,
    FXP_READ,
    FXP_STATUS,
    FXP_VERSION,
    FXP_WRITE,
)

from client import __main__ as headless
from client import session as mounted
from client.session import ClientError, MountedClient
from contracts.mounted import validate_mounted
from services.workspace_broker.server import Broker
from services.workspace_broker.server import create_app as create_broker_app

TOKEN = "test-mount-token-that-is-long-enough"
SLOT = "a" * 32
RUN = "b" * 32


class Gateway:
    def __init__(self, calls: list[str], broker: Broker | None = None) -> None:
        self.app = web.Application()
        self.app.router.add_route("*", "/{path:.*}", self.handle)
        self.calls = calls
        self.broker = broker
        self.wrong_export_key = False
        self.ssh_port = 2222
        self.export_client_key = asyncssh.generate_private_key("ssh-ed25519")
        self.opens: list[tuple[str, dict[str, Any]]] = []
        self.turns: list[dict[str, Any]] = []
        self.registrations: list[dict[str, Any]] = []
        self.cursors: list[int] = []
        self.cancellations: list[str] = []
        self.drop_next_open = False
        self.drop_stream = False
        self.fail_cleanup = False
        self.history_unavailable = False
        self.hold_stream = False
        self.collection_status = "complete"
        self.stream_started = asyncio.Event()
        self.stream_released = asyncio.Event()
        self.terminal: dict[str, Any] | None = None
        self.ready = False
        self.export_key = public_key(self.export_client_key)

    async def handle(self, request: web.Request) -> web.Response:
        self.calls.append(f"{request.method} {request.path}")
        if request.headers.get("Authorization") != f"Bearer {TOKEN}":
            return web.json_response(
                {"version": "v1", "error": "should-never-be-echoed"}, status=401
            )
        proof = request.headers["X-Session-Proof"]
        assert len(proof) == 64 and int(proof, 16)
        if request.path == "/v1/sessions":
            body = await request.json()
            assert body["version"] == "v1"
            self.opens.append((proof, body))
            if self.drop_next_open:
                self.drop_next_open = False
                assert request.transport is not None
                request.transport.close()
            return web.json_response(
                {
                    "version": "v1",
                    "session_id": body["session_id"],
                    "state": "pending_mount",
                }
            )
        path = request.path.split("/")
        session_id = path[3]
        assert all(
            proof == owner
            for owner, body in self.opens
            if session_id == body["session_id"]
        )
        session = {"version": "v1", "session_id": session_id, "state": "ready"}
        run = {"version": "v1", "session_id": session_id, "run_id": RUN}
        if request.method == "DELETE":
            if self.hold_stream:
                self.terminal = {
                    **run,
                    "run_id": self.turns[-1]["run_id"],
                    "execution_status": "cancelled",
                    "collection_status": self.collection_status,
                    "writers_stopped": True,
                    "continuation_ready": False,
                    "evidence_status": "not_required",
                    "errors": [],
                    "tokens": {},
                    "provenance": {},
                    "last_seq": 1,
                }
                self.stream_released.set()
            if self.fail_cleanup:
                return web.json_response(
                    {
                        **session,
                        "state": "failed",
                        "cleanup_status": "failed",
                        "errors": [{"stage": "cleanup", "code": "cleanup_unconfirmed"}],
                    },
                    status=502,
                )
            if self.broker is not None:
                await self.broker.revoke(SLOT)
            return web.json_response(
                {**session, "state": "closed", "cleanup_status": "success"}
            )
        if path[-1] == "tunnel":
            keys = await request.json()
            assert keys.pop("version") == "v1"
            self.registrations.append(keys)
            registration = (
                await self.broker.put(SLOT, {**keys, "mode": self.opens[-1][1]["mode"]})
                if self.broker is not None
                else {
                    "export_client_key": self.export_key,
                }
            )
            if self.wrong_export_key:
                registration["export_client_key"] = self.export_key
            return web.json_response(
                {
                    **registration,
                    "version": "v1",
                    "ssh_port": self.ssh_port,
                }
            )
        if path[-1] == "mount":
            if self.broker is not None:
                async with asyncio.timeout(2):
                    while not self.broker.ready(SLOT):
                        await asyncio.sleep(0.01)
            self.ready = True
            assert await request.json() == {"version": "v1"}
            return web.json_response({**session, "state": "pending_mount"})
        if len(path) == 4:
            assert self.ready
            return web.json_response(session)
        if path[-1] == "runs":
            body = await request.json()
            self.turns.append(body)
            return web.json_response(
                {**run, "run_id": body["run_id"], "state": "running"}
            )
        if path[-1] == "cancel":
            assert await request.json() == {"version": "v1"}
            self.cancellations.append(path[-2])
            return web.json_response({**run, "run_id": path[-2], "state": "running"})
        if path[-1] == "events":
            if self.hold_stream:
                self.stream_started.set()
                await self.stream_released.wait()
            cursor = int(request.query["after"])
            self.cursors.append(cursor)
            if self.history_unavailable:
                return web.json_response(
                    {
                        "version": "v1",
                        "error": "history_unavailable",
                        "earliest_seq": 2,
                        "run_status": {**run, "run_id": path[-2], "state": "running"},
                    },
                    status=409,
                )
            replay = [
                {"seq": 1, "type": "message", "text": "Файл обработан"},
                {
                    "seq": 2,
                    "type": "tool",
                    "tool": {
                        "type": "commandExecution",
                        "phase": "completed",
                        "exit_code": 0,
                    },
                },
                {
                    "seq": 3,
                    "type": "result",
                    "result": {
                        **run,
                        "run_id": path[-2],
                        "execution_status": "cancelled"
                        if path[-2] in self.cancellations
                        else "success",
                        "collection_status": self.collection_status,
                        "writers_stopped": True,
                        "continuation_ready": True,
                        "evidence_status": "not_required",
                        "errors": [],
                        "tokens": {},
                        "provenance": {},
                    },
                },
            ]
            partial = self.drop_stream
            if partial:
                replay = replay[:1]
                self.drop_stream = False
            text = "".join(
                json.dumps({"version": "v1", **event}) + "\n"
                for event in replay
                if event["seq"] > cursor
            )
            if partial:
                text += '{"seq": 2'
            return web.Response(text=text, content_type="application/x-ndjson")
        return web.json_response(
            {
                **run,
                "run_id": path[-1],
                "state": "terminal" if self.terminal is not None else "running",
                "result": self.terminal,
            }
        )


def public_key(key: asyncssh.SSHKey) -> str:
    return key.export_public_key("openssh").decode("ascii").strip()


def patch_export(
    monkeypatch: pytest.MonkeyPatch,
    calls: list[str],
    gateway: Gateway,
    *,
    folder: Path,
    mode: str = "rw",
    partial_write: bool = False,
    ssh_host: str = "127.0.0.1",
) -> None:
    class Connection:
        def close(self) -> None:
            calls.append("ssh_close")

        async def wait_closed(self) -> None:
            calls.append("ssh_closed")

    class Export:
        host_public_key = public_key(asyncssh.generate_private_key("ssh-ed25519"))

        def __init__(self, root: Path, **options: Any) -> None:
            assert root == folder and root.is_dir()
            assert options["mode"] == mode
            self.partial_write = partial_write

        async def connect(
            self, host: str, port: int, key: asyncssh.SSHKey, *, timeout: float
        ) -> Connection:
            assert (host, port) == (ssh_host, gateway.ssh_port)
            assert public_key(key) == gateway.export_key
            assert timeout > 0
            assert gateway.registrations[-1] == {
                "export_host_public_key": self.host_public_key,
            }
            calls.append("ssh_ready")
            return Connection()

        async def close(self, timeout: float = 5.0) -> bool:
            assert timeout > 0
            calls.append("export_drain")
            return not self.partial_write

    monkeypatch.setattr(mounted, "WorkspaceExport", Export)


def test_mount_run_reconnect_and_close_share_the_same_session(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    patch_export(monkeypatch, calls, gateway, folder=tmp_path)

    async def scenario() -> None:
        async with (
            TestServer(gateway.app) as server,
            MountedClient(str(server.make_url("/")), TOKEN) as client,
        ):
            # Идентификаторы сохраняются при потерянном ответе на POST.
            session = client.session(tmp_path, profile="mock", mode="rw")
            gateway.drop_next_open = True
            with pytest.raises(ClientError, match="gateway_transport_error"):
                await session.mount()
            assert len(gateway.opens) == 1
            assert (await session.mount())["state"] == "ready"
            assert gateway.opens[0] == gateway.opens[1]
            assert gateway.opens[0][1] == {
                "version": "v1",
                "session_id": session.session_id,
                "profile": "mock",
                "mode": "rw",
            }
            path = f"/v1/sessions/{session.session_id}"
            assert calls.index("ssh_ready") < calls.index(f"POST {path}/mount")
            assert calls.count(f"GET {path}") == 1

            run = await session.start_run(
                "обработай файл", timeout_s=5, task_id="B5.1", run_id=RUN
            )
            assert run["run_id"] == RUN
            assert (await session.run_status(RUN))["state"] == "running"
            gateway.drop_stream = True
            received = []
            async for event in session.events(RUN):
                received.append(event)
                if event["seq"] == 1:
                    assert (await session.cancel_run(RUN))["run_id"] == RUN
            assert [event["type"] for event in received] == [
                "message",
                "tool",
                "result",
            ]
            assert received[0]["text"] == "Файл обработан"
            assert received[1]["tool"]["exit_code"] == 0
            assert received[2]["result"]["execution_status"] == "cancelled"
            assert [call for call in calls if call.endswith("/cancel")] == [
                f"POST {path}/runs/{RUN}/cancel"
            ]
            assert gateway.cursors == [0, 1]
            assert gateway.turns == [
                {
                    "version": "v1",
                    "run_id": RUN,
                    "prompt": "обработай файл",
                    "timeout_s": 5,
                    "task_id": "B5.1",
                }
            ]

            gateway.terminal = {
                "version": "v0",
                "session_id": session.session_id,
                "run_id": RUN,
                "execution_status": "success",
                "collection_status": "complete",
                "writers_stopped": True,
                "continuation_ready": True,
                "evidence_status": "not_required",
                "errors": [],
                "tokens": {},
                "provenance": {},
            }
            with pytest.raises(ClientError, match="invalid_run_response"):
                await session.run_status(RUN)
            gateway.terminal.update(version="v1", run_id="f" * 32)
            with pytest.raises(ClientError, match="invalid_run_response"):
                await session.run_status(RUN)
            gateway.terminal = None

            gateway.collection_status = "invalid"
            with pytest.raises(ClientError, match="invalid_event"):
                async for event in session.events(RUN):
                    assert event["type"] != "result"

            gateway.history_unavailable = True
            with pytest.raises(ClientError, match="history_unavailable") as history:
                async for _ in session.events(RUN):
                    pytest.fail("История недоступна")
            assert history.value.earliest_seq == 2
            assert history.value.run_status["run_id"] == RUN

            report = await session.close()
            assert report.ok and report.export_drained and report.tunnel_closed
            assert await session.close() == report
            revoked = calls.index(f"DELETE {path}")
            assert revoked < calls.index("ssh_close") < calls.index("export_drain")
            assert calls.count(f"DELETE {path}") == 1

    asyncio.run(scenario())


def test_wrong_token_fails_before_tunnel_registration(tmp_path: Path) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)

    async def scenario() -> None:
        async with (
            TestServer(gateway.app) as server,
            MountedClient(
                str(server.make_url("/")), "wrong-mount-token-that-is-long-enough"
            ) as client,
        ):
            with pytest.raises(
                ClientError, match="authorization: unauthorized"
            ) as error:
                await client.session(tmp_path, profile="mock").mount()
            assert error.value.http_status == 401
            assert "should-never-be-echoed" not in str(error.value)

    asyncio.run(scenario())
    assert calls == ["POST /v1/sessions"]
    assert gateway.registrations == []


def test_headless_accepts_explicit_turn_timeout() -> None:
    arguments = headless._arguments().parse_args(
        [
            "--gateway",
            "http://127.0.0.1:8080",
            "--directory",
            ".",
            "--profile",
            "mock",
            "--prompt",
            "Prompt",
            "--timeout-s",
            "75",
        ]
    )
    assert arguments.timeout_s == 75


def test_headless_connects_to_separate_ssh_broker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    patch_export(
        monkeypatch, calls, gateway, folder=tmp_path, ssh_host="broker.example"
    )

    async def scenario() -> None:
        async with TestServer(gateway.app) as server:
            arguments = headless._arguments().parse_args(
                [
                    "--gateway",
                    str(server.make_url("/")),
                    "--directory",
                    str(tmp_path),
                    "--profile",
                    "mock",
                    "--prompt",
                    "Prompt",
                    "--ssh-host",
                    "broker.example",
                ]
            )
            async with asyncio.timeout(4):
                assert await headless._main(arguments, TOKEN) == 0

    asyncio.run(scenario())
    assert "ssh_ready" in calls


@pytest.mark.parametrize("host", ["", "bad host", "user@host", "host/path"])
def test_invalid_ssh_broker_address_is_rejected(host: str) -> None:
    with pytest.raises(ValueError, match="Недопустимый адрес SSH-брокера"):
        MountedClient("http://gateway.example", TOKEN, ssh_host=host)


def test_open_session_mounts_before_returning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    patch_export(monkeypatch, calls, gateway, folder=tmp_path)

    async def scenario() -> None:
        async with (
            TestServer(gateway.app) as server,
            MountedClient(str(server.make_url("/")), TOKEN) as client,
        ):
            session = await client.open_session(tmp_path, profile="mock")
            assert gateway.ready
            assert (await session.status())["state"] == "ready"
            assert (await session.close()).ok

    asyncio.run(scenario())
    assert "ssh_ready" in calls
    assert "export_drain" in calls


@pytest.mark.parametrize("fail_cleanup", [False, True])
def test_open_session_cleans_up_after_mount_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fail_cleanup: bool
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    gateway.drop_next_open = True
    gateway.fail_cleanup = fail_cleanup
    patch_export(monkeypatch, calls, gateway, folder=tmp_path)

    async def scenario() -> None:
        async with (
            TestServer(gateway.app) as server,
            MountedClient(str(server.make_url("/")), TOKEN) as client,
        ):
            with pytest.raises(ClientError, match="gateway_transport_error") as error:
                await client.open_session(tmp_path, profile="mock")
            notes = getattr(error.value, "__notes__", [])
            assert bool(notes) is fail_cleanup
            assert not client._sessions

    asyncio.run(scenario())
    assert any(call.startswith("DELETE /v1/sessions/") for call in calls)
    assert "export_drain" in calls


def test_open_session_cleans_up_after_cancellation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    patch_export(monkeypatch, calls, gateway, folder=tmp_path)

    async def scenario() -> None:
        started = asyncio.Event()

        async def pending_mount(_session: mounted.MountedSession) -> dict[str, Any]:
            started.set()
            await asyncio.Event().wait()
            return {}

        monkeypatch.setattr(mounted.MountedSession, "mount", pending_mount)
        async with MountedClient("http://gateway.example", TOKEN) as client:
            task = asyncio.create_task(client.open_session(tmp_path, profile="mock"))
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not client._sessions

    asyncio.run(scenario())
    assert "export_drain" in calls


@pytest.mark.parametrize(
    ("interrupt", "partial_write"),
    [(False, False), (True, False), (False, True)],
    ids=["stream", "interrupt", "partial_write"],
)
def test_headless_reports_run_outcome_collection_and_session_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    interrupt: bool,
    partial_write: bool,
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    gateway.hold_stream = interrupt
    gateway.collection_status = "incomplete"
    patch_export(
        monkeypatch, calls, gateway, folder=tmp_path, partial_write=partial_write
    )

    async def scenario() -> None:
        async with TestServer(gateway.app) as server:
            arguments = headless._arguments().parse_args(
                [
                    "--gateway",
                    str(server.make_url("/")),
                    "--directory",
                    str(tmp_path),
                    "--profile",
                    "mock",
                    "--prompt",
                    "обработай файл",
                ]
            )
            async with asyncio.timeout(4):
                if interrupt:
                    task = asyncio.create_task(headless._main(arguments, TOKEN))
                    await gateway.stream_started.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                else:
                    assert await headless._main(arguments, TOKEN) == int(partial_write)

    asyncio.run(scenario())
    output = capsys.readouterr()
    printed = [json.loads(line) for line in output.out.splitlines()]
    expected_events = ["session", "result", "session_closed"]
    if not interrupt:
        expected_events[1:1] = ["message", "tool"]
    assert [event["type"] for event in printed] == expected_events
    assert len(gateway.turns) == 1
    assert gateway.turns[0]["timeout_s"] == 180
    validate_mounted("event", printed[-2])
    recorded = printed[-2]["result"]
    assert recorded["run_id"] == gateway.turns[0]["run_id"]
    assert recorded["execution_status"] == ("cancelled" if interrupt else "success")
    assert recorded["collection_status"] == "incomplete"
    assert printed[-1]["ok"] is not partial_write
    assert printed[-1]["export_drained"] is not partial_write
    assert printed[-1]["partial_write"] is partial_write
    warnings = [
        "Сбор результатов не подтверждён. "
        "Изменения в рабочей папке могли сохраниться частично."
    ]
    if partial_write:
        warnings.append(headless.PARTIAL_WRITE_WARNING)
    assert output.err.splitlines() == warnings
    if interrupt:
        path = f"/v1/sessions/{recorded['session_id']}"
        assert calls.index(f"DELETE {path}") < calls.index(
            f"GET {path}/runs/{recorded['run_id']}"
        )


@pytest.mark.parametrize("handshake", ["success", "wrong_key", "tcp_refusal"])
def test_reverse_broker_relays_sftp_only_with_registered_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, handshake: str
) -> None:
    work = tmp_path / "files"
    work.mkdir()
    fixture = work / "bytes.bin"
    fixture.write_bytes(b"\xff\x00")

    async def scenario(ipc: Path) -> None:
        broker = Broker(ipc, tmp_path / "broker-state")
        socket_path = ipc / f"{SLOT}.sock"
        gateway = Gateway([], broker)
        gateway.wrong_export_key = handshake == "wrong_key"
        listen_reverse = asyncssh.listen_reverse

        async def listen(*args: Any, **kwargs: Any) -> asyncssh.SSHAcceptor:
            acceptor = await listen_reverse(*args, **kwargs)
            gateway.ssh_port = acceptor.get_port()
            return acceptor

        monkeypatch.setattr(asyncssh, "listen_reverse", listen)
        broker_app = create_broker_app(broker, TOKEN, ssh_host="127.0.0.1", ssh_port=0)
        async with (
            TestServer(broker_app),
            TestServer(gateway.app) as server,
            MountedClient(str(server.make_url("/")), TOKEN, timeout=5) as client,
        ):
            if handshake == "wrong_key":
                session = client.session(work, profile="mock")
                with pytest.raises(ClientError, match="ssh_tunnel_failed"):
                    await session.mount()
                assert (await session.close()).ok
                assert not any(call.endswith("/mount") for call in gateway.calls)
                assert (
                    len([call for call in gateway.calls if call.startswith("DELETE")])
                    == 1
                )
                assert not socket_path.exists()
                return

            session = client.session(work, profile="mock")
            if handshake == "tcp_refusal":
                descriptors: list[int] = []

                async def refuse_connection(
                    *args: Any, **kwargs: Any
                ) -> asyncssh.SSHServerConnection:
                    descriptors.append(session._exporter._tree.fd)
                    raise ConnectionRefusedError

                with monkeypatch.context() as patch:
                    patch.setattr(asyncssh, "connect_reverse", refuse_connection)
                    with pytest.raises(ClientError, match="ssh_tunnel_failed"):
                        await session.mount()
                (descriptor,) = descriptors
                with pytest.raises(OSError):
                    os.fstat(descriptor)
                assert not any(call.endswith("/mount") for call in gateway.calls)
                assert not socket_path.exists()
            assert (await session.mount())["state"] == "ready"
            if handshake == "tcp_refusal":
                assert len(gateway.registrations) == 2
                assert gateway.registrations[0] == gateway.registrations[1]
            assert broker.slots[SLOT].mode == "rw"
            reader, writer = await asyncio.open_unix_connection(socket_path)

            async def exchange(kind: int, payload: bytes, expected: int) -> SSHPacket:
                writer.write(UInt32(len(payload) + 1) + Byte(kind) + payload)
                await writer.drain()
                length = int.from_bytes(await reader.readexactly(4), "big")
                response = SSHPacket(await reader.readexactly(length))
                assert response.get_byte() == expected
                return response

            try:
                async with asyncio.timeout(3):
                    version = await exchange(FXP_INIT, UInt32(3), FXP_VERSION)
                    assert version.get_uint32() == 3
                    opened = await exchange(
                        FXP_OPEN,
                        UInt32(1)
                        + String(b"bytes.bin")
                        + UInt32(asyncssh.FXF_READ | asyncssh.FXF_WRITE)
                        + UInt32(0),
                        FXP_HANDLE,
                    )
                    assert opened.get_uint32() == 1
                    handle = String(opened.get_string())
                    data = await exchange(
                        FXP_READ, UInt32(2) + handle + UInt64(0) + UInt32(2), FXP_DATA
                    )
                    assert data.get_uint32() == 2 and data.get_string() == b"\xff\x00"
                    changed = await exchange(
                        FXP_WRITE,
                        UInt32(3) + handle + UInt64(0) + String(b"\xfe\x00"),
                        FXP_STATUS,
                    )
                    assert changed.get_uint32() == 3 and changed.get_uint32() == FX_OK
                    closed = await exchange(FXP_CLOSE, UInt32(4) + handle, FXP_STATUS)
                    assert closed.get_uint32() == 4 and closed.get_uint32() == FX_OK
                assert fixture.read_bytes() == b"\xfe\x00"
                assert (await session.close()).ok
                assert SLOT not in broker.slots
                assert await asyncio.wait_for(reader.read(), timeout=1) == b""
            finally:
                writer.close()
                await writer.wait_closed()

    # AF_UNIX ограничивает длину пути, а tmp_path на macOS превышает лимит.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="broker-") as ipc:
        asyncio.run(scenario(Path(ipc)))


def test_failed_server_cleanup_does_not_hide_local_export_revocation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []
    gateway = Gateway(calls)
    patch_export(monkeypatch, calls, gateway, folder=tmp_path, mode="ro")

    async def scenario() -> None:
        async with (
            TestServer(gateway.app) as server,
            MountedClient(str(server.make_url("/")), TOKEN) as client,
        ):
            session = client.session(tmp_path, profile="mock", mode="ro")
            await session.mount()
            assert gateway.opens[0][1]["mode"] == "ro"
            gateway.fail_cleanup = True
            report = await session.close()
            assert report.export_drained and report.tunnel_closed
            assert report.server_error is not None
            assert report.server_error.code == "cleanup_unconfirmed"
            assert report.server and report.server["cleanup_status"] == "failed"
            assert not report.ok
            gateway.fail_cleanup = False
            assert (await session.close()).ok

    asyncio.run(scenario())

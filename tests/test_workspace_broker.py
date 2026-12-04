"""Проверки привязки, SFTP-потока и завершения обратного SSH-сеанса."""

import asyncio
import socket
import stat
import struct
import tempfile
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Any

import asyncssh
import pytest
from aiohttp.test_utils import TestClient, TestServer
from aiohttp.web import HTTPConflict

from services.workspace_broker.server import Broker, create_app, openssh

TOKEN = "workspace-broker-test-token"
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
REF = "a" * 32
OTHER_REF = "b" * 32


def key() -> asyncssh.SSHKey:
    return asyncssh.generate_private_key("ssh-ed25519")


def registration(host: asyncssh.SSHKey, mode: str = "rw") -> dict[str, str]:
    return {
        "export_host_public_key": openssh(host),
        "mode": mode,
    }


def test_slot_binding_and_broker_identity_survive_restart(tmp_path: Path) -> None:
    async def scenario() -> None:
        ipc, state = tmp_path / "ipc", tmp_path / "state"
        broker = Broker(ipc, state)
        host = key()
        payload = registration(host)
        first = await broker.put(REF, payload)
        assert first == await broker.put(REF, payload)
        slot = state / "slots" / f"{REF}.json"
        state_key = state / "ssh_host_ed25519_key"
        assert slot.is_file()
        assert stat.S_IMODE(state_key.stat().st_mode) == 0o600
        assert first == {"export_client_key": openssh(broker.identity)}

        restarted = Broker(ipc, state)
        assert first == await restarted.put(REF, payload)
        assert not restarted.ready(REF)
        with pytest.raises(HTTPConflict):
            await restarted.put(OTHER_REF, payload)
        with pytest.raises(HTTPConflict):
            await restarted.put(REF, registration(host, "ro"))
        with pytest.raises(HTTPConflict):
            await restarted.put(REF, registration(key()))
        await restarted.revoke(REF)
        await restarted.revoke(REF)
        await restarted.revoke(OTHER_REF)
        assert not slot.exists()
        restored = Broker(ipc, state)
        assert openssh(restored.identity) == first["export_client_key"]
        for ref in (REF, OTHER_REF):
            assert ref not in restored.slots
            with pytest.raises(HTTPConflict):
                await restored.put(ref, payload)

    asyncio.run(scenario())


class ExportAuth(asyncssh.SSHServer):
    def __init__(
        self,
        identity: str,
        auth_start: asyncio.Event | None = None,
        permit_auth: asyncio.Event | None = None,
    ) -> None:
        self.identity = identity
        self.auth_start = auth_start
        self.permit_auth = permit_auth

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(
        self, username: str, presented: asyncssh.SSHKey
    ) -> bool:
        if self.auth_start is not None:
            self.auth_start.set()
        if self.permit_auth is not None:
            await self.permit_auth.wait()
        return username == "workspace" and openssh(presented) == self.identity


async def eventually(predicate: Callable[[], bool]) -> None:
    async with asyncio.timeout(4):
        while not predicate():
            await asyncio.sleep(0.01)


async def sftp_packet(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, request: bytes
) -> bytes:
    writer.write(struct.pack(">I", len(request)) + request)
    await writer.drain()
    length = struct.unpack(">I", await asyncio.wait_for(reader.readexactly(4), 4))[0]
    assert length <= 8192
    return await asyncio.wait_for(reader.readexactly(length), 4)


async def stat_bytes(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, path: bytes
) -> int:
    # SFTP v3 FXP_STAT возвращает FXP_ATTRS с флагом размера.
    packet = await sftp_packet(
        reader, writer, struct.pack(">BII", 17, 1, len(path)) + path
    )
    packet_type, request_id, flags, size = struct.unpack(">BIIQ", packet[:17])
    assert (packet_type, request_id, flags & 1) == (105, 1, 1)
    return size


async def closed(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        with suppress(ConnectionResetError):
            assert await asyncio.wait_for(reader.read(), 4) == b""
    finally:
        writer.close()
        with suppress(ConnectionResetError):
            await writer.wait_closed()


def test_reverse_slots_authenticate_and_serve_the_registered_export(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    async def scenario(ipc: Path) -> None:
        state = tmp_path / "state"
        broker = Broker(ipc, state)
        main_host, other_host, unknown_host = key(), key(), key()
        original_listen_reverse = asyncssh.listen_reverse
        ssh_port = 0
        opened: list[str] = []

        async def capture_port(*args: Any, **kwargs: Any) -> asyncssh.SSHAcceptor:
            nonlocal ssh_port
            acceptor = await original_listen_reverse(*args, **kwargs)
            ssh_port = acceptor.get_port()
            return acceptor

        monkeypatch.setattr(asyncssh, "listen_reverse", capture_port)
        app = create_app(broker, TOKEN, ssh_host="127.0.0.1", ssh_port=0)

        async def connect(
            host: asyncssh.SSHKey,
            identity: str,
            ref: str,
            auth_start: asyncio.Event | None = None,
            permit_auth: asyncio.Event | None = None,
            sftp: bool = True,
        ) -> asyncssh.SSHServerConnection:
            def export(channel: asyncssh.SSHServerChannel) -> asyncssh.SFTPServer:
                opened.append(ref)
                return asyncssh.SFTPServer(
                    channel, chroot=str(tmp_path / ("files-" + ref))
                )

            return await asyncssh.connect_reverse(
                "127.0.0.1",
                ssh_port,
                config=None,
                login_timeout=4,
                server_host_keys=[host],
                server_factory=lambda: ExportAuth(identity, auth_start, permit_auth),
                sftp_factory=export if sftp else None,
                sftp_version=3,
            )

        for ref, content in ((REF, b"one"), (OTHER_REF, b"other")):
            directory = tmp_path / ("files-" + ref)
            directory.mkdir()
            (directory / "size").write_bytes(content)

        async with TestClient(TestServer(app)) as api:
            uri = f"/v1/slots/{REF}"
            other_uri = f"/v1/slots/{OTHER_REF}"
            assert (await api.put(uri, json=registration(main_host))).status == 401
            initial = await api.put(uri, headers=HEADERS, json=registration(main_host))
            assert initial.status == 200
            broker_keys = await initial.json()
            broker_key = broker_keys["export_client_key"]
            assert (
                await api.put(other_uri, headers=HEADERS, json=registration(main_host))
            ).status == 409
            assert (
                await api.put(uri, headers=HEADERS, json=registration(other_host))
            ).status == 409
            second = await api.put(
                other_uri, headers=HEADERS, json=registration(other_host, "ro")
            )
            assert second.status == 200
            assert await second.json() == broker_keys

            with pytest.raises(asyncssh.Error):
                await connect(unknown_host, broker_key, REF)
            with pytest.raises(asyncssh.Error):
                await connect(main_host, openssh(unknown_host), REF)
            assert not list(ipc.iterdir())
            assert not broker.ready(REF)

            auth_start, permit_auth = asyncio.Event(), asyncio.Event()
            pending = asyncio.create_task(
                connect(main_host, broker_key, REF, auth_start, permit_auth)
            )
            await asyncio.wait_for(auth_start.wait(), 4)
            assert not broker.ready(REF)
            assert not list(ipc.iterdir())
            permit_auth.set()
            async with (
                await pending as main,
                await connect(other_host, broker_key, OTHER_REF) as other,
            ):
                await eventually(lambda: broker.ready(REF) and broker.ready(OTHER_REF))
                assert await (await api.get(uri, headers=HEADERS)).json() == {
                    "ready": True
                }
                with pytest.raises(asyncssh.Error):
                    await connect(main_host, broker_key, REF)
                main_socket = ipc / f"{REF}.sock"
                other_socket = ipc / f"{OTHER_REF}.sock"
                assert sorted(opened) == [REF, OTHER_REF]
                for path in (main_socket, other_socket):
                    info = path.lstat()
                    assert stat.S_ISSOCK(info.st_mode)
                    assert stat.S_IMODE(info.st_mode) == 0o600
                main_stream = await asyncio.open_unix_connection(main_socket)
                other_stream = await asyncio.open_unix_connection(other_socket)
                for (reader, writer), size in (
                    (main_stream, 3),
                    (other_stream, 5),
                ):
                    version = await sftp_packet(
                        reader, writer, struct.pack(">BI", 1, 3)
                    )
                    assert struct.unpack(">BI", version[:5]) == (2, 3)
                    assert await stat_bytes(reader, writer, b"/size") == size

                with pytest.raises(OSError):
                    await asyncio.open_unix_connection(main_socket)
                assert broker.ready(REF)
                assert broker.ready(OTHER_REF)
                assert sorted(opened) == [REF, OTHER_REF]

                drain = asyncio.StreamWriter.drain
                blocked = asyncio.Event()

                async def pause_delivery(writer: asyncio.StreamWriter) -> None:
                    if writer.get_extra_info("sockname") == str(main_socket):
                        blocked.set()
                        await asyncio.Future()
                    await drain(writer)

                with monkeypatch.context() as backpressure:
                    backpressure.setattr(asyncio.StreamWriter, "drain", pause_delivery)
                    assert await stat_bytes(*main_stream, b"/size") == 3
                    await asyncio.wait_for(blocked.wait(), 4)
                    assert (await api.delete(uri, headers=HEADERS)).status == 204
                await closed(*main_stream)
                await asyncio.wait_for(main.wait_closed(), 4)
                assert REF not in broker.slots
                assert not main_socket.exists()
                assert await (await api.get(uri, headers=HEADERS)).json() == {
                    "ready": False
                }
                assert (await api.delete(uri, headers=HEADERS)).status == 204
                assert broker.ready(OTHER_REF)

                other.abort()
                await asyncio.wait_for(other.wait_closed(), 4)
                await closed(*other_stream)
                await eventually(lambda: broker.slots[OTHER_REF].owner is None)
                assert not broker.ready(OTHER_REF)
                assert not other_socket.exists()

            for host, ref in ((main_host, REF), (other_host, OTHER_REF)):
                with pytest.raises(asyncssh.Error):
                    await connect(host, broker_key, ref)

            rejected_ref, rejected_host = "d" * 32, key()
            await broker.put(rejected_ref, registration(rejected_host))
            async with await connect(
                rejected_host, broker_key, REF, sftp=False
            ) as no_sftp:
                await asyncio.wait_for(no_sftp.wait_closed(), 4)
            assert broker.slots[rejected_ref].claimed
            assert not broker.ready(rejected_ref)
            assert not (ipc / f"{rejected_ref}.sock").exists()

            pending_ref, pending_host = "e" * 32, key()
            await broker.put(pending_ref, registration(pending_host))
            async with await connect(pending_host, broker_key, REF) as pending_export:
                await eventually(lambda: broker.ready(pending_ref))
                response = await api.delete(f"/v1/slots/{pending_ref}", headers=HEADERS)
                assert response.status == 204
                await asyncio.wait_for(pending_export.wait_closed(), 4)
                assert not (ipc / f"{pending_ref}.sock").exists()

            detached_ref, detached_host = "f" * 32, key()
            detached_socket = ipc / f"{detached_ref}.sock"
            await broker.put(detached_ref, registration(detached_host))
            async with await connect(detached_host, broker_key, REF) as detached:
                await eventually(lambda: broker.ready(detached_ref))
                reader, writer = await asyncio.open_unix_connection(detached_socket)
                await sftp_packet(reader, writer, struct.pack(">BI", 1, 3))
                writer.close()
                await writer.wait_closed()
                await asyncio.wait_for(detached.wait_closed(), 4)
                await eventually(lambda: broker.slots[detached_ref].owner is None)
                assert not broker.ready(detached_ref)
                assert not detached_socket.exists()

            next_ref = "c" * 32
            next_host = key()
            await broker.put(next_ref, registration(next_host))
            async with await connect(next_host, broker_key, REF) as active:
                await eventually(lambda: broker.ready(next_ref))
                assert (ipc / f"{next_ref}.sock").exists()
                await asyncio.wait_for(api.close(), 4)
                await asyncio.wait_for(active.wait_closed(), 4)
                assert not list(ipc.iterdir())

        stale = ipc / f"{next_ref}.sock"
        with socket.socket(socket.AF_UNIX) as orphan:
            orphan.bind(str(stale))
        preserved = ipc / f"{REF}.sock"
        preserved.write_text("regular file")
        third = Broker(ipc, state)
        assert third.slots[OTHER_REF].claimed
        assert third.slots[next_ref].claimed
        assert not third.ready(OTHER_REF)
        assert not stale.exists()
        assert preserved.read_text() == "regular file"

    # AF_UNIX ограничивает длину пути, а tmp_path на macOS превышает лимит.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="broker-") as ipc:
        asyncio.run(scenario(Path(ipc)))

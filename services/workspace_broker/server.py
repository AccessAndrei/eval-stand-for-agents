"""Обратный SSH и передача SFTP в драйвер рабочих областей."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import stat
import tempfile
from collections.abc import AsyncIterator
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path

import asyncssh
from aiohttp import web

from services.common import (
    WORKSPACE_SSH_KEEPALIVE_INTERVAL_S,
    WORKSPACE_SSH_KEEPALIVE_MISSES,
)
from services.common.http import authenticated
from services.common.storage import atomic_json, sync_directory

WORKSPACE_REF = re.compile(r"[0-9a-f]{32}")
SFTP_SETUP_TIMEOUT = 8
REVOKE_TIMEOUT = 5
STREAM_CHUNK = 64 * 1024
SSH_USERNAME = "workspace"
LOGGER = logging.getLogger(__name__)


def public_key(value: object) -> asyncssh.SSHKey:
    if not isinstance(value, str) or any(char in value for char in "\r\n\x00"):
        raise ValueError("Некорректный ключ Ed25519")
    fields = value.split(maxsplit=2)
    if len(fields) < 2 or fields[0] != "ssh-ed25519":
        raise ValueError("Некорректный ключ Ed25519")
    try:
        key = asyncssh.import_public_key(" ".join(fields[:2]))
    except asyncssh.KeyImportError as error:
        raise ValueError("Некорректный ключ Ed25519") from error
    if key.get_algorithm() != "ssh-ed25519":
        raise ValueError("Некорректный ключ Ed25519")
    return key


def openssh(key: asyncssh.SSHKey) -> str:
    return key.export_public_key("openssh").decode().strip()


def private_key(path: Path) -> asyncssh.SSHKey:
    if not path.exists():
        key = asyncssh.generate_private_key("ssh-ed25519")
        descriptor, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
        temporary = Path(name)
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(key.export_private_key("openssh"))
                handle.flush()
                os.fsync(handle.fileno())
            temporary.replace(path)
            sync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
        raise ValueError("Некорректные права на секретный SSH-ключ")
    key = asyncssh.read_private_key(path)
    if key.get_algorithm() != "ssh-ed25519":
        raise ValueError("Некорректный ключ Ed25519")
    return key


def unlink_socket(path: Path, identity: os.stat_result | None = None) -> None:
    try:
        info = path.lstat()
        if stat.S_ISSOCK(info.st_mode) and (
            identity is None or os.path.samestat(info, identity)
        ):
            path.unlink()
    except FileNotFoundError:
        pass


@dataclass
class Slot:
    ref: str
    export_host_key: str
    mode: str
    owner: ReverseClient | None = None
    claimed: bool = False
    revoked: bool = False

    def binding(self) -> dict[str, str | bool]:
        return {
            "export_host_public_key": self.export_host_key,
            "mode": self.mode,
            "claimed": self.claimed,
        }


class Broker:
    def __init__(self, ipc: Path, state: Path) -> None:
        self.ipc = ipc
        self.ipc.mkdir(mode=0o700, parents=True, exist_ok=True)
        for path in self.ipc.glob("*.sock"):
            if WORKSPACE_REF.fullmatch(path.stem):
                unlink_socket(path)
        state.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.bindings = state / "slots"
        self.bindings.mkdir(mode=0o700, exist_ok=True)
        self.identity = private_key(state / "ssh_host_ed25519_key")
        self.closed_refs = state / "closed_refs.sqlite3"
        with closing(sqlite3.connect(self.closed_refs)) as database:
            database.execute(
                "CREATE TABLE IF NOT EXISTS closed_refs (ref TEXT PRIMARY KEY)"
            )
        self.connections: set[ReverseClient] = set()
        self.closing = False
        self.slots: dict[str, Slot] = {}
        self.exports: dict[str, Slot] = {}
        self.lock = asyncio.Lock()
        for path in self.bindings.glob("*.json"):
            ref = path.stem
            if not WORKSPACE_REF.fullmatch(ref):
                raise ValueError("Некорректная запись рабочей области")
            data = json.loads(path.read_bytes())
            slot = Slot(
                ref,
                openssh(public_key(data["export_host_public_key"])),
                data["mode"],
                claimed=data["claimed"],
                revoked=self.is_closed(ref),
            )
            if slot.export_host_key in self.exports:
                raise ValueError("Повторный SSH-ключ экспорта")
            self.slots[ref] = slot
            self.exports[slot.export_host_key] = slot

    def is_closed(self, ref: str) -> bool:
        with closing(sqlite3.connect(self.closed_refs)) as database:
            return (
                database.execute(
                    "SELECT 1 FROM closed_refs WHERE ref = ?", (ref,)
                ).fetchone()
                is not None
            )

    def save(self, slot: Slot) -> None:
        atomic_json(self.bindings / f"{slot.ref}.json", slot.binding())

    async def put(self, ref: str, payload: object) -> dict[str, str]:
        if (
            not isinstance(payload, dict)
            or payload.keys() != {"export_host_public_key", "mode"}
            or payload["mode"] not in ("ro", "rw")
        ):
            raise ValueError("Некорректная привязка рабочей области")
        export_host_key = openssh(public_key(payload["export_host_public_key"]))
        mode = payload["mode"]
        async with self.lock:
            if self.is_closed(ref):
                raise web.HTTPConflict(text="Рабочая область закрыта")
            slot = self.slots.get(ref)
            if slot is None:
                if export_host_key in self.exports:
                    raise web.HTTPConflict(text="SSH-ключ экспорта уже зарегистрирован")
                slot = Slot(ref, export_host_key, mode)
                self.save(slot)
                self.slots[ref] = slot
                self.exports[export_host_key] = slot
            elif (
                slot.revoked
                or slot.export_host_key != export_host_key
                or slot.mode != mode
            ):
                raise web.HTTPConflict(text="Конфликт привязки SSH-туннеля")
        return {"export_client_key": openssh(self.identity)}

    def ready(self, ref: str) -> bool:
        slot = self.slots.get(ref)
        return bool(slot and not slot.revoked and slot.owner and slot.owner.ready)

    async def revoke(self, ref: str) -> None:
        async with self.lock:
            slot = self.slots.get(ref)
            owner = slot.owner if slot else None
            if slot:
                slot.revoked = True
            if owner:
                owner.abort()
            try:
                with closing(sqlite3.connect(self.closed_refs)) as database, database:
                    database.execute(
                        "INSERT OR IGNORE INTO closed_refs VALUES (?)", (ref,)
                    )
            finally:
                if owner:
                    async with asyncio.timeout(REVOKE_TIMEOUT):
                        await owner.wait_closed()
            unlink_socket(self.ipc / f"{ref}.sock")
            if slot:
                (self.bindings / f"{ref}.json").unlink(missing_ok=True)
                sync_directory(self.bindings)
                del self.slots[ref]
                self.exports.pop(slot.export_host_key, None)

    async def shutdown(self) -> None:
        self.closing = True
        connections = tuple(self.connections)
        for connection in connections:
            connection.abort()
        async with asyncio.timeout(REVOKE_TIMEOUT):
            await asyncio.gather(
                *(connection.wait_closed() for connection in connections)
            )


async def pipe_stream(
    reader: asyncio.StreamReader | asyncssh.SSHReader[bytes],
    writer: asyncio.StreamWriter | asyncssh.SSHWriter[bytes],
) -> None:
    while data := await reader.read(STREAM_CHUNK):
        writer.write(data)
        await writer.drain()


class ReverseClient(asyncssh.SSHClient):
    def __init__(self, broker: Broker) -> None:
        self.broker = broker
        self.connection: asyncssh.SSHClientConnection
        self.slot: Slot | None = None
        self.lifecycle: asyncio.Task[None] | None = None
        self.sftp_ready = False

    @property
    def ready(self) -> bool:
        return bool(
            self.slot
            and not self.slot.revoked
            and self.sftp_ready
            and not self.connection.is_closed()
        )

    def connection_made(self, conn: asyncssh.SSHClientConnection) -> None:
        self.connection = conn
        self.broker.connections.add(self)
        if self.broker.closing:
            conn.abort()

    def validate_host_public_key(
        self, host: str, addr: str, port: int, key: asyncssh.SSHKey
    ) -> bool:
        slot = self.broker.exports.get(openssh(key))
        if self.broker.closing or slot is None or slot.revoked:
            return False
        if self.slot is not None:
            return self.slot is slot and slot.owner is self
        if slot.owner is not None or slot.claimed:
            return False
        self.slot = slot
        return True

    def public_key_auth_requested(self) -> asyncssh.SSHKey | None:
        slot = self.slot
        if (
            self.broker.closing
            or slot is None
            or slot.revoked
            or slot.claimed
            or slot.owner is not None
        ):
            return None
        # AsyncSSH calls this after verifying the selected host key signature.
        slot.owner = self
        return self.broker.identity

    def auth_completed(self) -> None:
        slot = self.slot
        if (
            self.broker.closing
            or slot is None
            or slot.revoked
            or slot.owner is not self
        ):
            self.abort()
            return
        slot.claimed = True
        self.lifecycle = asyncio.create_task(self.serve_slot(slot))

    def abort(self) -> None:
        self.connection.abort()

    async def wait_closed(self) -> None:
        await self.connection.wait_closed()
        if self.lifecycle is not None:
            await asyncio.shield(self.lifecycle)

    def release(self) -> None:
        self.broker.connections.discard(self)
        if self.slot is not None and self.slot.owner is self:
            self.slot.owner = None

    def connection_lost(self, exc: Exception | None) -> None:
        if self.slot is not None and not self.slot.revoked and self.sftp_ready:
            LOGGER.warning(
                "workspace_ssh_lost ref=%s error_type=%s disconnect_code=%s keepalive_timeout=%s",
                self.slot.ref,
                type(exc).__name__ if exc is not None else "eof",
                exc.code if isinstance(exc, asyncssh.DisconnectError) else None,
                isinstance(exc, asyncssh.ConnectionLost)
                and exc.reason == "Server not responding to keepalive",
            )
        if self.lifecycle is None:
            self.release()

    async def serve_slot(self, slot: Slot) -> None:
        path = self.broker.ipc / f"{slot.ref}.sock"
        peer: asyncio.Future[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = (
            asyncio.get_running_loop().create_future()
        )
        listener: asyncio.Server | None = None
        identity: os.stat_result | None = None

        def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            if peer.done() or slot.revoked or self.connection.is_closed():
                writer.transport.abort()
                return
            peer.set_result((reader, writer))

        try:
            self.broker.save(slot)
            if slot.revoked or self.connection.is_closed():
                return
            async with asyncio.timeout(SFTP_SETUP_TIMEOUT):
                ssh_in, ssh_out, _ = await self.connection.open_session(
                    subsystem="sftp", encoding=None
                )
            listener = await asyncio.start_unix_server(
                accept, path=path, start_serving=False
            )
            identity = path.lstat()
            path.chmod(0o600)
            await listener.start_serving()
            if ssh_in.is_closing():
                return
            self.sftp_ready = True

            sftp_closed = asyncio.create_task(ssh_in.wait_closed())
            try:
                done, _ = await asyncio.wait(
                    (peer, sftp_closed), return_when=asyncio.FIRST_COMPLETED
                )
                if sftp_closed in done:
                    return
                listener.close()
                reader, writer = peer.result()
                end = await bridge(reader, writer, ssh_in, ssh_out, sftp_closed)
                LOGGER.info("workspace_sftp_closed ref=%s source=%s", slot.ref, end)
            finally:
                sftp_closed.cancel()
                await asyncio.gather(sftp_closed, return_exceptions=True)
        except (OSError, TimeoutError, asyncssh.Error) as error:
            LOGGER.warning(
                "workspace_sftp_failed ref=%s error_type=%s",
                slot.ref,
                type(error).__name__,
            )
        finally:
            self.sftp_ready = False
            self.abort()
            try:
                if listener is not None:
                    listener.close()
                if peer.done():
                    writer = peer.result()[1]
                    writer.transport.abort()
                    with suppress(OSError):
                        await writer.wait_closed()
                else:
                    peer.cancel()
                if listener is not None:
                    await listener.wait_closed()
                if identity is not None:
                    unlink_socket(path, identity)
            except OSError as error:
                LOGGER.warning(
                    "Ошибка удаления сокета SFTP для %s: %s", slot.ref, error
                )
            finally:
                await self.connection.wait_closed()
                self.release()


async def bridge(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    ssh_in: asyncssh.SSHWriter[bytes],
    ssh_out: asyncssh.SSHReader[bytes],
    sftp_closed: asyncio.Task[None],
) -> str:
    transfers = (
        asyncio.create_task(pipe_stream(reader, ssh_in)),
        asyncio.create_task(pipe_stream(ssh_out, writer)),
    )
    try:
        done, _ = await asyncio.wait(
            (*transfers, sftp_closed), return_when=asyncio.FIRST_COMPLETED
        )
        for task in done:
            task.result()
        if sftp_closed in done or transfers[1] in done:
            return "sftp_peer"
        return "sshfs_peer"
    finally:
        for task in transfers:
            task.cancel()
        await asyncio.gather(*transfers, return_exceptions=True)


def create_app(
    broker: Broker, token: str, *, ssh_host: str = "0.0.0.0", ssh_port: int = 2222
) -> web.Application:
    async def lifecycle(_app: web.Application) -> AsyncIterator[None]:
        listener = await asyncssh.listen_reverse(
            ssh_host,
            ssh_port,
            config=None,
            client_factory=lambda: ReverseClient(broker),
            username=SSH_USERNAME,
            known_hosts=([], [], [], [], [], [], []),
            server_host_key_algs=["ssh-ed25519"],
            # [] loads default identity files in AsyncSSH 2.24.1.
            # None leaves key selection to public_key_auth_requested().
            client_keys=None,
            agent_path=None,
            agent_forwarding=False,
            x509_trusted_certs=None,
            preferred_auth="publickey",
            gss_kex=False,
            gss_auth=False,
            host_based_auth=False,
            kbdint_auth=False,
            password_auth=False,
            disable_trivial_auth=True,
            login_timeout=8,
            keepalive_interval=WORKSPACE_SSH_KEEPALIVE_INTERVAL_S,
            keepalive_count_max=WORKSPACE_SSH_KEEPALIVE_MISSES,
        )
        try:
            yield
        finally:
            listener.close()
            await broker.shutdown()
            async with asyncio.timeout(REVOKE_TIMEOUT):
                await listener.wait_closed()

    async def health(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ready"})

    async def slot(request: web.Request) -> web.Response:
        ref = request.match_info["workspace_ref"]
        if not WORKSPACE_REF.fullmatch(ref):
            raise web.HTTPBadRequest(text="Некорректная ссылка рабочей области")
        try:
            if request.method == "PUT":
                return web.json_response(await broker.put(ref, await request.json()))
            if request.method == "GET":
                return web.json_response({"ready": broker.ready(ref)})
            await broker.revoke(ref)
            return web.Response(status=204)
        except ValueError as error:
            raise web.HTTPBadRequest(
                text="Некорректная привязка рабочей области"
            ) from error
        except (OSError, TimeoutError, sqlite3.Error) as error:
            raise web.HTTPServiceUnavailable(
                text="Операция с SSH-туннелем не завершена"
            ) from error

    app = web.Application(middlewares=[authenticated(token)], client_max_size=4096)
    app.cleanup_ctx.append(lifecycle)
    app.router.add_get("/health", health)
    for method in ("PUT", "GET", "DELETE"):
        app.router.add_route(method, "/v1/slots/{workspace_ref}", slot)
    return app


def main() -> None:
    broker = Broker(
        Path(os.environ.get("WORKSPACE_IPC", "/ipc")),
        Path(os.environ.get("BROKER_STATE", "/state/workspace-broker")),
    )
    web.run_app(
        create_app(broker, os.environ["BROKER_TOKEN"]),
        host="0.0.0.0",
        port=8084,
        access_log=None,
    )


if __name__ == "__main__":
    main()

"""Границы файлового доступа по настоящему SFTP v3 на loopback."""

import asyncio
import errno
import os
from collections.abc import AsyncIterator, Iterator
from contextlib import aclosing, asynccontextmanager, contextmanager
from pathlib import Path

import asyncssh
import pytest

from baf.runner.mounted_batch import TRACE_RESERVE_BYTES, _spend_work_capacity
from client import export as export_module
from client.export import WorkspaceExport
from services.common.storage import Storage, StorageBudgetExceeded


@asynccontextmanager
async def connect(
    export: WorkspaceExport,
    key: asyncssh.SSHKey,
    *,
    host_key: asyncssh.SSHKey | None = None,
    offered_key: asyncssh.SSHKey | None = None,
    username: str = "workspace",
) -> AsyncIterator[asyncssh.SSHClientConnection]:
    outcome: asyncio.Future[asyncssh.SSHClientConnection] = (
        asyncio.get_running_loop().create_future()
    )
    expected_host = host_key or asyncssh.import_public_key(export.host_public_key)

    def failed(conn: asyncssh.SSHClientConnection, error: Exception) -> None:
        outcome.set_exception(error)

    async with asyncssh.listen_reverse(
        "127.0.0.1",
        0,
        username=username,
        client_keys=[offered_key or key],
        known_hosts=([expected_host], [], [], [], [], [], []),
        config=None,
        agent_path=None,
        login_timeout=5,
        acceptor=outcome.set_result,
        error_handler=failed,
    ) as listener:
        starting = asyncio.create_task(
            export.connect("127.0.0.1", listener.get_port(), key, timeout=5)
        )
        try:
            async with asyncio.timeout(5):
                ssh = await outcome
                await starting
            async with ssh:
                yield ssh
        finally:
            starting.cancel()
            await asyncio.gather(starting, return_exceptions=True)


def test_rw_keeps_protected_input_hidden_entries_and_outside_files_safe(
    tmp_path: Path,
) -> None:
    root = tmp_path / "fixture"
    root.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"outside")
    (root / "alias").symlink_to(outside)
    (root / "parent-alias").symlink_to(tmp_path, target_is_directory=True)
    os.link(outside, root / "hard-alias")
    (root / "data" / "input").mkdir(parents=True)
    (root / "data" / "input" / "stats.py").write_bytes(b"protected")
    (root / "vcs" / ".git").mkdir(parents=True)
    (root / "binary").write_bytes(b"\xff\x00\xc0")

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        export = WorkspaceExport(
            root, mode="rw", write_limit=128, protected_paths=["data/input"]
        )
        async with export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client(sftp_version=3) as sftp,
            ):
                assert set(await sftp.listdir("/")) == {"data", "vcs", "binary"}
                assert await sftp.listdir("vcs") == []
                async with sftp.open("binary", "rb") as binary:
                    assert await binary.read() == b"\xff\x00\xc0"
                async with sftp.open("data/input/stats.py", "rb") as protected:
                    assert await protected.read() == b"protected"
                for path in (
                    "/../outside.txt",
                    "parent-alias/outside.txt",
                    "alias",
                    "hard-alias",
                    "vcs/.GIT",
                    "data/../binary",
                ):
                    with pytest.raises(asyncssh.SFTPError):
                        await sftp.stat(path)
                for path in ("alias", "hard-alias", "data/input/stats.py"):
                    with pytest.raises(asyncssh.SFTPError):
                        await sftp.open(path, "wb")
                for old, new in (("data", "renamed"), ("vcs", "renamed-vcs")):
                    with pytest.raises(asyncssh.SFTPError):
                        await sftp.posix_rename(old, new)
                async with sftp.open("draft", "wb") as draft:
                    await draft.write(b"answer")
                with pytest.raises(asyncssh.SFTPError):
                    await sftp.symlink("draft", "copy")
                with pytest.raises(asyncssh.SFTPError):
                    await sftp.link("draft", "copy")
                with pytest.raises(asyncssh.SFTPError):
                    await sftp.rename("draft", "binary")
                await sftp.rename("draft", "answer")
        assert await export.close() is True

    asyncio.run(run())
    assert outside.read_bytes() == b"outside"
    assert (root / "data" / "input" / "stats.py").read_bytes() == b"protected"
    assert (root / "binary").read_bytes() == b"\xff\x00\xc0"
    assert (root / "answer").read_bytes() == b"answer"


def test_ro_requires_pinned_host_key_and_exact_client_key(tmp_path: Path) -> None:
    (tmp_path / "original").write_bytes(b"safe")

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        wrong = asyncssh.generate_private_key("ssh-ed25519")
        for options, error in (
            ({"offered_key": wrong}, asyncssh.PermissionDenied),
            ({"host_key": wrong}, asyncssh.HostKeyNotVerifiable),
            ({"username": "other"}, asyncssh.PermissionDenied),
        ):
            async with WorkspaceExport(tmp_path, mode="ro", write_limit=0) as export:
                with pytest.raises(error):
                    async with connect(export, key, **options):
                        pytest.fail("Недоверенное SSH-подключение")
        async with WorkspaceExport(tmp_path, mode="ro", write_limit=0) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
            ):
                async with sftp.open("original", "rb") as file:
                    assert await file.read() == b"safe"
                    with pytest.raises(asyncssh.SFTPError):
                        await file.setstat(asyncssh.SFTPAttrs(size=0))
                with pytest.raises(asyncssh.SFTPError):
                    await sftp.open("original", "wb")
                with pytest.raises(asyncssh.SFTPError):
                    await sftp.remove("original")
                with pytest.raises(asyncssh.SFTPError):
                    await sftp.mkdir("created")
                with pytest.raises(asyncssh.ChannelOpenError):
                    await ssh.create_process(command="true")
                assert await export.close() is True
                await asyncio.wait_for(ssh.wait_closed(), timeout=1)

    asyncio.run(run())
    assert (tmp_path / "original").read_bytes() == b"safe"
    assert not (tmp_path / "created").exists()


def test_write_limit_covers_sparse_extensions_rewrites_and_new_objects(
    tmp_path: Path,
) -> None:
    target = tmp_path / "file"
    target.write_bytes(b"ab")

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with WorkspaceExport(
            tmp_path, mode="rw", write_limit=8, entry_limit=1
        ) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
            ):
                async with sftp.open("file", "r+b") as file:
                    await file.write(b"end", offset=5)
                    await file.write(b"XY", offset=0)
                    with pytest.raises(asyncssh.SFTPError, match="лимит"):
                        await file.setstat(asyncssh.SFTPAttrs(size=9))
                    with pytest.raises(asyncssh.SFTPError, match="лимит"):
                        await file.write(b"Q", offset=0)
                    assert await file.read(offset=0) == b"XY\0\0\0end"
                await sftp.mkdir("once")
                await sftp.rmdir("once")
                with pytest.raises(asyncssh.SFTPError, match="лимит"):
                    await sftp.open("empty", "wb")
            assert await export.close() is True

    asyncio.run(run())
    assert target.read_bytes() == b"XY\0\0\0end"


def test_sftp_transfers_exact_fit_reserve_on_write_and_growth(tmp_path: Path) -> None:
    limit = TRACE_RESERVE_BYTES + 8
    storage = Storage(tmp_path, limit)
    reserve = storage.reserve("attempt", limit)
    root = tmp_path / "work"
    root.mkdir()

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with WorkspaceExport(
            root,
            mode="rw",
            write_limit=8,
            spend_write=lambda size: _spend_work_capacity(storage, reserve, size),
        ) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
                sftp.open("answer", "w+b") as answer,
            ):
                await answer.write(b"ok", offset=4)
                assert reserve.stat().st_size == TRACE_RESERVE_BYTES + 2
                assert storage.used() == limit
                with pytest.raises(StorageBudgetExceeded):
                    Storage(tmp_path, limit).reserve("competitor", 1)
                await answer.setstat(asyncssh.SFTPAttrs(size=8))
                assert reserve.stat().st_size == TRACE_RESERVE_BYTES
                assert storage.used() == limit
                with pytest.raises(asyncssh.SFTPError, match="лимит"):
                    await answer.setstat(asyncssh.SFTPAttrs(size=9))
            assert await export.close()

    asyncio.run(run())
    assert (root / "answer").read_bytes() == b"\0\0\0\0ok\0\0"


def test_stale_handle_after_local_replace_cannot_write_to_old_inode(
    tmp_path: Path,
) -> None:
    (tmp_path / "file").write_bytes(b"old")

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with WorkspaceExport(tmp_path, mode="rw", write_limit=32) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
            ):
                async with sftp.open("file", "r+b") as file:
                    (tmp_path / "new").write_bytes(b"local edit")
                    os.replace(tmp_path / "new", tmp_path / "file")
                    with pytest.raises(asyncssh.SFTPError):
                        await file.write(b"agent edit")

    asyncio.run(run())
    assert (tmp_path / "file").read_bytes() == b"local edit"


@pytest.mark.parametrize("release_fails", [False, True])
def test_partial_local_write_yields_unconfirmed_drain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, release_fails: bool
) -> None:
    write = os.pwrite

    def partial(fd: int, data: bytes, offset: int) -> int:
        return write(fd, data[:1], offset)

    monkeypatch.setattr(os, "pwrite", partial)

    @contextmanager
    def reserve(size: int) -> Iterator[None]:
        try:
            yield
        finally:
            if release_fails and size:
                raise OSError(errno.EIO, "Ошибка освобождения резерва")

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with WorkspaceExport(
            tmp_path, mode="rw", write_limit=32, spend_write=reserve
        ) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
            ):
                async with sftp.open("file", "wb") as file:
                    assert not export.partial_write
                    message = (
                        "Ошибка освобождения резерва"
                        if release_fails
                        else "Неполная запись"
                    )
                    with pytest.raises(asyncssh.SFTPFailure, match=message):
                        await file.write(b"foo")
                assert await export.close() is False
                assert await export.close() is False
                assert export.partial_write

    asyncio.run(run())
    assert (tmp_path / "file").read_bytes() == b"f"


def test_overlapping_root_listings_each_see_all_200_entries(tmp_path: Path) -> None:
    expected = {f"file-{number:03d}-" + "x" * 90 for number in range(200)}
    for name in expected:
        (tmp_path / name).write_bytes(b"")

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with WorkspaceExport(tmp_path, mode="ro", write_limit=0) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
            ):
                listings = await asyncio.gather(sftp.listdir("/"), sftp.listdir("/"))
                for listing in listings:
                    assert len(listing) == 200
                    assert set(listing) == expected

    asyncio.run(run())


def test_git_cannot_be_selected_by_path_or_alias(tmp_path: Path) -> None:
    internal = tmp_path / ".git" / "objects"
    internal.mkdir(parents=True)
    alias = tmp_path / "ordinary-name"
    alias.symlink_to(internal, target_is_directory=True)

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        for excluded in (internal, alias):
            async with WorkspaceExport(excluded, mode="ro", write_limit=0) as export:
                with pytest.raises(ValueError, match=r"\.git"):
                    await export.connect("127.0.0.1", 1, key, timeout=5)

    asyncio.run(run())


def test_directory_handle_counts_against_limit_and_rejects_local_move(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "root"
    directory = root / "directory"
    directory.mkdir(parents=True)
    names = {f"file-{number:03d}" for number in range(200)}
    for name in names:
        (directory / name).write_bytes(b"")
    (root / "available").write_bytes(b"safe")
    monkeypatch.setattr(export_module, "_MAX_OPEN_HANDLES", 1)

    async def run() -> None:
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with WorkspaceExport(root, mode="ro", write_limit=0) as export:
            async with (
                connect(export, key) as ssh,
                ssh.start_sftp_client() as sftp,
            ):
                async with aclosing(sftp.scandir("directory")) as entries:
                    assert (await anext(entries)).filename in names
                    with pytest.raises(asyncssh.SFTPError, match="лимит дескрипторов"):
                        await sftp.open("available", "rb")
                    directory.rename(tmp_path / "moved")
                    directory.mkdir()
                    (tmp_path / "moved" / "private").write_bytes(b"outside")
                    with pytest.raises(asyncssh.SFTPError, match="изменён локально"):
                        async for entry in entries:
                            assert entry.filename in names
                async with sftp.open("available", "rb") as available:
                    assert await available.read() == b"safe"

    asyncio.run(run())


def test_cancel_during_handshake_closes_outbound_connection(tmp_path: Path) -> None:
    async def run() -> None:
        connected = asyncio.Event()
        disconnected = asyncio.Event()

        async def wait_on_connection(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            connected.set()
            try:
                await reader.read()
                disconnected.set()
            finally:
                writer.close()
                await writer.wait_closed()

        listener = await asyncio.start_server(wait_on_connection, "127.0.0.1", 0)
        port = listener.sockets[0].getsockname()[1]
        key = asyncssh.generate_private_key("ssh-ed25519")
        async with (
            listener,
            WorkspaceExport(tmp_path, mode="rw", write_limit=32) as export,
        ):
            starting = asyncio.create_task(
                export.connect("127.0.0.1", port, key, timeout=5)
            )
            await asyncio.wait_for(connected.wait(), timeout=1)
            starting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await starting
            with pytest.raises(RuntimeError, match="закрыт"):
                await export.connect("127.0.0.1", port, key, timeout=5)
            await asyncio.wait_for(disconnected.wait(), timeout=1)
            assert await export.close() is True

    asyncio.run(run())

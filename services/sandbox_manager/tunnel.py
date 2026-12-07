"""Узкий CONNECT-туннель фиксированного exec-server, stdout и stderr раздельно."""

import asyncio
import logging
import secrets
from collections.abc import Awaitable, Callable

from contracts.mounted import validate_mounted
from services.common.processes import read_bounded

from .docker import DockerError
from .manager import Manager, ManagerError, MountedExecutor

LOG = logging.getLogger(__name__)


class PipeError(ConnectionError):
    def __init__(self, direction: str, operation: str, error: Exception) -> None:
        self.direction = direction
        self.operation = operation
        self.error_type = type(error).__name__
        super().__init__(f"{direction}:{operation}:{self.error_type}")


async def _pipe(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    direction: str,
    *,
    on_eof: Callable[[], Awaitable[None]] | None = None,
) -> None:
    operation = "read"
    try:
        while chunk := await reader.read(65536):
            operation = "write"
            writer.write(chunk)
            await writer.drain()
            operation = "read"
        if on_eof is not None:
            operation = "observe_eof"
            await on_eof()
        operation = "write_eof"
        if writer.can_write_eof():
            writer.write_eof()
    except TimeoutError:
        raise
    except (OSError, RuntimeError) as error:
        raise PipeError(direction, operation, error) from error


async def _request(
    reader: asyncio.StreamReader, token: str
) -> tuple[str, str, str, str]:
    async with asyncio.timeout(5):
        header = await reader.readuntil(b"\r\n\r\n")
    lines = header.decode("ascii").split("\r\n")
    method, path, protocol = lines[0].split(" ")
    prefix = "/v1/environments/"
    if method != "CONNECT" or protocol != "HTTP/1.1" or not path.startswith(prefix):
        raise ManagerError("invalid_connect", 400)
    headers: dict[str, str] = {}
    for line in lines[1:-2]:
        key, value = line.split(":", 1)
        key = key.lower()
        if key in headers:
            raise ManagerError("duplicate_header", 400)
        headers[key] = value.strip()
    if not secrets.compare_digest(headers.get("authorization", ""), "Bearer " + token):
        raise ManagerError("unauthorized", 401)
    handle = path[len(prefix) :]
    run_id, project = headers.get("x-run-id", ""), headers.get("x-project-id", "")
    session_id = headers.get("x-session-id", "")
    validate_mounted(
        "manager_turn",
        {
            "version": "v1",
            "run_id": run_id,
            "project_id": project,
            "handle": handle,
            "session_id": session_id,
        },
    )
    return handle, run_id, project, session_id


async def connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    manager: Manager,
    token: str,
) -> None:
    link: MountedExecutor | None = None
    bridge: asyncio.Future | None = None
    tasks: list[asyncio.Task] = []
    connected = False
    try:
        handle, run_id, project, session_id = await _request(reader, token)
        executor = await manager.connect_mounted(handle, run_id, project, session_id)
        link = executor
        process = executor.process
        assert process.stdin and process.stdout and process.stderr
        writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        await writer.drain()
        connected = True

        async def executor_output_eof() -> None:
            # Проверяем вход до отправки EOF клиенту. Иначе тот закроет свой
            # конец в ответ, и ранний выход исполнителя будет выглядеть штатным.
            if reader.at_eof() or executor.stop_requested.is_set() or executor.failure:
                return
            returncode = process.returncode
            await manager.mounted_transport_failure(
                executor, returncode=returncode or None
            )
            if executor.failure:
                LOG.warning(
                    "exec_server_unexpected_eof session_id=%s run_id=%s returncode=%s",
                    executor.session_id,
                    executor.run_id,
                    returncode,
                )

        async def monitor_executor() -> None:
            returncode = await process.wait()
            if returncode != 0 and not executor.failure:
                await manager.mounted_transport_failure(executor, returncode=returncode)
                if executor.failure:
                    LOG.warning(
                        "exec_server_exited session_id=%s run_id=%s returncode=%d",
                        executor.session_id,
                        executor.run_id,
                        returncode,
                    )

        tasks = [
            asyncio.create_task(_pipe(reader, process.stdin, "client_to_docker")),
            asyncio.create_task(
                _pipe(
                    process.stdout,
                    writer,
                    "docker_to_client",
                    on_eof=executor_output_eof,
                )
            ),
            asyncio.create_task(read_bounded(process.stderr, 16384)),
            asyncio.create_task(monitor_executor()),
        ]
        async with asyncio.timeout(executor.timeout_s):
            bridge = asyncio.gather(*tasks)
            stop = asyncio.create_task(executor.stop_requested.wait())
            tasks.append(stop)
            done, _ = await asyncio.wait(
                {bridge, stop}, return_when=asyncio.FIRST_COMPLETED
            )
            if bridge not in done:
                return
            await bridge
            await process.wait()
        stderr, truncated = tasks[2].result()
        # Этот поток не содержит управляющее окружение и не попадает в протокол.
        if stderr or truncated:
            LOG.warning(
                "exec_server_stderr session_id=%s run_id=%s captured_bytes=%d truncated=%s",
                session_id,
                run_id,
                len(stderr),
                truncated,
            )
    except Exception as error:
        if connected and link is not None:
            timed_out = isinstance(error, TimeoutError)
            returncode = link.process.returncode
            if not link.stop_requested.is_set() and (timed_out or returncode != 0):
                await manager.mounted_transport_failure(
                    link, timed_out=timed_out, returncode=returncode
                )
                if not timed_out and link.failure:
                    LOG.warning(
                        "exec_server_bridge_failed session_id=%s run_id=%s "
                        "direction=%s operation=%s error_type=%s returncode=%s",
                        link.session_id,
                        link.run_id,
                        error.direction if isinstance(error, PipeError) else "bridge",
                        error.operation if isinstance(error, PipeError) else "unknown",
                        error.error_type
                        if isinstance(error, PipeError)
                        else type(error).__name__,
                        returncode,
                    )
        elif not connected:
            if isinstance(error, ManagerError):
                status = error.http_status
            else:
                status = 502 if isinstance(error, DockerError) else 400
            writer.write(
                f"HTTP/1.1 {status} Rejected\r\nConnection: close\r\n\r\n".encode()
            )
            try:
                await writer.drain()
            except (ConnectionError, OSError):
                pass
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if bridge is not None:
            await asyncio.gather(bridge, return_exceptions=True)
        if link is not None:
            writer.close()
            try:
                await manager.close_mounted_executor(link)
            except DockerError:
                LOG.warning(
                    "exec_server_stop_unconfirmed session_id=%s run_id=%s",
                    link.session_id,
                    link.run_id,
                )
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def serve_tunnel(
    manager: Manager, token: str, host: str, port: int
) -> asyncio.Server:
    if len(token) < 24:
        raise ValueError("manager_token_required")
    return await asyncio.start_server(
        lambda reader, writer: connection(reader, writer, manager, token),
        host,
        port,
        limit=16384,
    )

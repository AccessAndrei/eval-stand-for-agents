"""Прозрачный stdio → CONNECT; stdout содержит только байты исполнителя."""

import asyncio
import os
import sys
from urllib.parse import urlsplit

CONNECT_TIMEOUT_S = 10
CONNECT_HEADER_LIMIT = 65_536
HEADER_END = b"\r\n\r\n"


async def connect_tunnel(
    manager_url: str,
    *,
    token: str,
    project: str,
    handle: str,
    session_id: str,
    run_id: str,
    limit: int = CONNECT_HEADER_LIMIT,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    address = urlsplit(manager_url)
    if address.scheme != "http" or not address.hostname:
        raise ValueError("Требуется внутренний HTTP-адрес менеджера")
    if any(
        "\r" in item or "\n" in item
        for item in (handle, token, project, run_id, session_id)
    ):
        raise ValueError("Недопустимый заголовок")
    writer: asyncio.StreamWriter | None = None
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT_S):
            reader, writer = await asyncio.open_connection(
                address.hostname, address.port or 8082, limit=limit
            )
        async with asyncio.timeout(CONNECT_TIMEOUT_S):
            writer.write(
                (
                    f"CONNECT /v1/environments/{handle} HTTP/1.1\r\n"
                    f"Host: {address.hostname}\r\nAuthorization: Bearer {token}\r\n"
                    f"X-Project-ID: {project}\r\nX-Run-ID: {run_id}\r\n"
                    f"X-Session-ID: {session_id}\r\n\r\n"
                ).encode()
            )
            await writer.drain()
            header = await reader.readuntil(HEADER_END)
            if len(header) - len(
                HEADER_END
            ) > CONNECT_HEADER_LIMIT or not header.startswith(b"HTTP/1.1 200 "):
                raise ConnectionError("Менеджер отклонил канал")
            return reader, writer
    except BaseException:
        if writer is not None:
            writer.transport.abort()
        raise


async def relay() -> None:
    reader, writer = await connect_tunnel(
        os.environ["MANAGER_TUNNEL_URL"],
        token=os.environ["MANAGER_TOKEN"],
        project=os.environ["PROJECT_ID"],
        handle=os.environ["SANDBOX_HANDLE"],
        session_id=os.environ["SANDBOX_SESSION_ID"],
        run_id=os.environ["RUN_ID"],
    )
    loop = asyncio.get_running_loop()
    stdin = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(stdin)
    transport, _ = await loop.connect_read_pipe(lambda: protocol, sys.stdin.buffer)

    async def upload() -> None:
        while chunk := await stdin.read(65536):
            writer.write(chunk)
            await writer.drain()
        writer.write_eof()

    async def download() -> None:
        while chunk := await reader.read(65536):
            await asyncio.to_thread(sys.stdout.buffer.write, chunk)
            await asyncio.to_thread(sys.stdout.buffer.flush)

    tasks = [asyncio.create_task(upload()), asyncio.create_task(download())]
    try:
        # Ответ EOF может прийти до stdin: не оставлять relay висящим.
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
        if tasks[0] in done:
            await tasks[1]
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        transport.close()
        writer.close()
        await writer.wait_closed()


if __name__ == "__main__":
    try:
        asyncio.run(relay())
    except (
        OSError,
        ValueError,
        asyncio.IncompleteReadError,
        asyncio.LimitOverrunError,
    ):
        print("Канал исполнителя недоступен", file=sys.stderr)
        raise SystemExit(1)

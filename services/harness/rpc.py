"""Один канал к процессу Codex без повторной отправки запросов."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any


class RpcError(RuntimeError):
    pass


class RpcEOF(RpcError):
    """Канал завершился без ошибки разбора сообщения."""


class Rpc:
    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        on_event: Callable[[dict], Awaitable[None]],
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.on_event = on_event
        self.pending: dict[int, asyncio.Future] = {}
        self.sequence = 0

    async def send(self, message: dict) -> None:
        self.writer.write(json.dumps(message, ensure_ascii=False).encode() + b"\n")
        await self.writer.drain()

    async def call(self, method: str, params: dict, timeout: float = 30) -> Any:
        self.sequence += 1
        request_id = self.sequence
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = future
        try:
            async with asyncio.timeout(timeout):
                await self.send({"id": request_id, "method": method, "params": params})
                return await future
        finally:
            self.pending.pop(request_id, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                # Ответ мог прийти, пока отправка ещё ждала drain.
                future.exception()

    async def read(self) -> None:
        try:
            while line := await self.reader.readline():
                message = json.loads(line)
                if not isinstance(message, dict):
                    raise ValueError("Кадр JSON-RPC должен быть объектом")
                message_id = message.get("id")
                if message_id is not None and type(message_id) not in {int, str}:
                    raise ValueError("Недопустимый идентификатор JSON-RPC")
                if "method" in message:
                    if "id" in message:
                        # Нет интерактивных разрешений или динамических инструментов.
                        await self.send(
                            {
                                "id": message["id"],
                                "error": {
                                    "code": -32601,
                                    "message": "Unsupported request",
                                },
                            }
                        )
                    else:
                        await self.on_event(message)
                elif message_id in self.pending:
                    future = self.pending[message_id]
                    if not future.done():
                        if "error" in message:
                            future.set_exception(RpcError("Codex отклонил запрос"))
                        else:
                            future.set_result(message["result"])
        except (OSError, ValueError, KeyError, TypeError, RpcError) as error:
            raise RpcError("Канал Codex потерян") from error
        else:
            raise RpcEOF("Канал Codex закрыт")
        finally:
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(RpcError("Канал Codex потерян"))

"""Локальный Web UI для работы с агентом через общий клиент."""

from __future__ import annotations

import argparse
import asyncio
import os
import secrets
from collections.abc import Callable, Coroutine
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any

from nicegui import app, background_tasks, ui
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from client.session import (
    DEFAULT_RUN_TIMEOUT_S,
    PARTIAL_WRITE_WARNING,
    MountedClient,
    MountedSession,
    collection_warning,
)

CLOSE_TIMEOUT = 90
UI_HOST = "127.0.0.1"
UI_PORT = 8765
RESULTS = {
    "success": "успех",
    "command_error": "ошибка команды",
    "timeout": "истёк таймаут",
    "sandbox_error": "ошибка сандбокса",
    "transport_error": "ошибка транспорта",
    "provider_error": "ошибка модели или провайдера",
    "auth_error": "ошибка авторизации модели",
    "cancelled": "отменён",
    "interrupted": "прерван",
    "budget_exceeded": "исчерпан бюджет токенов",
    "storage_budget_exceeded": "исчерпан лимит хранилища",
    "not_started": "не запущен",
}


def _error(operation: str, error: Exception) -> str:
    status = getattr(error, "http_status", None)
    if status in (401, 403):
        return "Gateway отклонил токен или доступ к сессии."
    code = getattr(error, "code", None)
    if code == "storage_budget_exceeded":
        return "Gateway исчерпал лимит хранилища."
    if operation == "connect":
        if code in {
            "export_failed",
            "mount_failed",
            "mount_timeout",
            "ssh_tunnel_failed",
            "tunnel_not_ready",
        }:
            return "Не удалось смонтировать выбранную папку."
        return (
            "Не удалось подключиться. Проверьте адрес, профиль и доступность Gateway."
        )
    return "Операция не подтверждена сервером."


class _Chat:
    def __init__(self, notify: Callable[[str, str], None]) -> None:
        self.notify = notify
        self._client = AsyncExitStack()
        self._session: MountedSession | None = None
        self._task: asyncio.Task[Any] | None = None
        self._closing_task: asyncio.Task[bool] | None = None
        self._run_id: str | None = None
        self._cursor = 0

    async def connect(
        self, address: str, token: str, folder: Path, profile: str, mode: str
    ) -> None:
        self._task = asyncio.current_task()
        self._closing_task = None
        try:
            client = await self._client.enter_async_context(
                MountedClient(address, token)
            )
            self._session = client.session(folder, profile=profile, mode=mode)
            await self._session.mount()
            self.notify("ready", f"Папка подключена в /work ({mode}).")
        except Exception as error:
            message = _error("connect", error)
            if await self._release():
                self.notify("disconnected", message)
            else:
                self.notify(
                    "cleanup_failed", message + " Освобождение сессии не подтверждено."
                )
        finally:
            self._task = None

    async def send(self, prompt: str) -> None:
        session = self._session
        if session is None:
            return
        self._task = asyncio.current_task()
        self._run_id = secrets.token_hex(16)
        self._cursor = 0
        try:
            await session.start_run(
                prompt, timeout_s=DEFAULT_RUN_TIMEOUT_S, run_id=self._run_id
            )
        except Exception as error:
            if getattr(error, "http_status", None) in (400, 401, 403, 404, 409, 507):
                self._run_id = None
                self.notify("ready", _error("send", error))
            else:
                self.notify(
                    "paused", "Приём сообщения не подтверждён. Проверьте поток."
                )
            self._task = None
            return
        await self.watch()

    async def watch(self) -> None:
        session, run_id = self._session, self._run_id
        if session is None or run_id is None:
            return
        self._task = asyncio.current_task()
        try:
            async for event in session.events(
                run_id,
                after=self._cursor,
                timeout=DEFAULT_RUN_TIMEOUT_S + CLOSE_TIMEOUT,
            ):
                self._cursor = event["seq"]
                event_type = event["type"]
                if event_type == "message":
                    self.notify("chat", event["text"])
                elif event_type == "result":
                    await self._finish(event["result"], session.mode)
                    return
                elif event_type == "tool":
                    tool = event["tool"]
                    subject = (
                        "Команда"
                        if tool["type"] == "commandExecution"
                        else "Правка файла"
                    )
                    if tool["phase"] == "started":
                        action = "началась"
                    elif tool.get("status") == "failed":
                        action = "не удалась"
                    else:
                        action = "завершилась"
                    code = tool.get("exit_code")
                    details = f" (код {code})" if type(code) is int else ""
                    self.notify("log", f"{subject} {action}{details}.")
        except Exception as error:
            if getattr(error, "code", None) != "history_unavailable":
                self.notify("paused", _error("stream", error))
                return
            oldest = getattr(error, "earliest_seq", None)
            message = "Часть событий недоступна."
            if type(oldest) is int and oldest > self._cursor:
                self._cursor = oldest - 1
                message += f" Первый доступный номер - {oldest}."
            self.notify("log", message)
            status = getattr(error, "run_status", None)
            if status is not None and status["state"] == "terminal":
                await self._finish(status["result"], session.mode)
            else:
                self.notify(
                    "paused",
                    "Запуск продолжается. Доступную часть потока можно возобновить.",
                )
        finally:
            self._task = None

    def _log_outcome(self, result: dict[str, Any], mode: str) -> str:
        code = result.get("execution_status")
        message = (
            RESULTS.get(code, "неизвестный исход")
            if isinstance(code, str)
            else "неизвестный исход"
        )
        self.notify("log", f"Исход запуска - {message}.")
        if warning := collection_warning(result, mode):
            self.notify("log", warning)
        return message

    async def _finish(self, result: dict[str, Any], mode: str) -> None:
        self._run_id = None
        message = self._log_outcome(result, mode)
        if not result["continuation_ready"]:
            if any(
                error.get("code") == "workspace_mount_lost"
                for error in result.get("errors", [])
            ):
                self.notify("log", "Связь с рабочей папкой потеряна.")
            if await self._release():
                self.notify("disconnected", f"Сессия закрылась ({message}).")
            else:
                self.notify("cleanup_failed", "Освобождение сессии не подтверждено.")
        else:
            self.notify("ready", f"Запуск завершён ({message}).")

    async def cancel(self) -> None:
        if self._session is None or self._run_id is None:
            return
        try:
            await self._session.cancel_run(self._run_id)
            self.notify("log", "Запрос на отмену принят.")
        except Exception as error:
            self.notify("log", _error("cancel", error))

    async def disconnect(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if await self._release():
            self.notify("disconnected", "Сессия закрыта.")
        else:
            self.notify("cleanup_failed", "Освобождение сессии не подтверждено.")

    async def _release(self) -> bool:
        if self._closing_task is None:
            self._closing_task = asyncio.create_task(self._close_session())
        return await asyncio.shield(self._closing_task)

    async def _close_session(self) -> bool:
        session, self._session = self._session, None
        run_id, self._run_id = self._run_id, None
        ok = True
        try:
            if session is not None:
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    report = await session.close()
                    ok = report.ok
                    if report.partial_write:
                        self.notify("log", PARTIAL_WRITE_WARNING)
        except Exception:
            ok = False
        if session is not None and run_id is not None:
            try:
                async with asyncio.timeout(5):
                    if isinstance(
                        result := (await session.run_status(run_id)).get("result"), dict
                    ):
                        self._log_outcome(result, session.mode)
                    else:
                        self.notify("log", "Итог запуска пока не подтверждён.")
            except Exception as error:
                self.notify("log", _error("stream", error))
        try:
            async with asyncio.timeout(5):
                await self._client.aclose()
        except Exception:
            ok = False
        return ok


class _LoopbackOnly:
    def __init__(self, app: ASGIApp, port: int) -> None:
        self.app = app
        self.host = f"{UI_HOST}:{port}".encode("ascii")
        self.origin = b"http://" + self.host

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        kind = scope["type"]
        if kind not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return
        headers = scope["headers"]
        hosts = [value for name, value in headers if name == b"host"]
        origins = [value for name, value in headers if name == b"origin"]
        allowed_origin = origins == [self.origin] or (kind == "http" and not origins)
        if hosts != [self.host] or not allowed_origin:
            if kind == "websocket":
                await send({"type": "websocket.close", "code": 1008})
            else:
                await send(
                    {"type": "http.response.start", "status": 403, "headers": []}
                )
                await send({"type": "http.response.body", "body": b"Forbidden"})
            return

        async def protect_page(message: Message) -> None:
            if message["type"] == "http.response.start" and any(
                name == b"content-type" and value.startswith(b"text/html")
                for name, value in message["headers"]
            ):
                message["headers"] = [
                    *message["headers"],
                    (b"cache-control", b"no-store"),
                    (b"x-frame-options", b"DENY"),
                ]
            await send(message)

        await self.app(
            scope,
            receive,
            protect_page if kind == "http" else send,
        )


@dataclass(slots=True)
class _Conversation:
    directory: Path
    profile: str
    mode: str
    controller: _Chat = field(init=False)
    state: str = "connecting"
    status: str = "Подключение и монтирование папки…"
    entries: list[tuple[str, str]] = field(default_factory=list)


class _WebClient:
    def __init__(
        self, address: str, token: str, directories: tuple[Path, ...], profile: str
    ) -> None:
        self.address = address
        self._token = token
        self.directories = directories
        self.profile = profile
        self.conversation: _Conversation | None = None
        self.views: set[Callable[[], None]] = set()

    @property
    def can_connect(self) -> bool:
        return self.conversation is None or self.conversation.state == "disconnected"

    def connect(self, directory: Path, profile: str, mode: str) -> None:
        if not self.can_connect:
            return
        chat = _Conversation(directory, profile, mode)
        chat.controller = _Chat(partial(self._notification, chat))
        self.conversation = chat
        self.update()
        background_tasks.create(
            chat.controller.connect(self.address, self._token, directory, profile, mode)
        )

    def update(self) -> None:
        for view in tuple(self.views):
            view()

    def _notification(self, chat: _Conversation, kind: str, text: str) -> None:
        if chat is not self.conversation:
            return
        if kind in {"chat", "log"}:
            chat.entries.append((kind, text))
        elif chat.state != "disconnecting" or kind in {
            "disconnected",
            "cleanup_failed",
        }:
            chat.state, chat.status = kind, text
        self.update()

    async def close(self) -> None:
        chat = self.conversation
        if chat is not None and chat.state not in {"disconnected", "cleanup_failed"}:
            await chat.controller.disconnect()


class _ChatPage:
    def __init__(self, desktop: _WebClient) -> None:
        self.desktop = desktop
        self.displayed: _Conversation | None = None
        self.rendered = 0

        ui.query(".nicegui-content").classes("p-0")
        with ui.header(bordered=True).classes(
            "h-16 items-center bg-white text-slate-900"
        ):
            ui.label("eval-stand-for-agents").classes("font-semibold")
        with ui.column().classes(
            "mx-auto w-full max-w-4xl h-[calc(100dvh-64px)] p-5 gap-4"
        ):
            with ui.row().classes("w-full items-end gap-3") as self.setup:
                self.directory = ui.select(
                    {i: str(path) for i, path in enumerate(desktop.directories)},
                    value=0,
                    label="Папка",
                ).classes("w-full")
                self.profile = ui.input("Профиль", value=desktop.profile)
                self.mode = ui.select(
                    {"rw": "Чтение и запись", "ro": "Только чтение"},
                    value="rw",
                    label="Режим",
                )
                ui.button("Подключить", on_click=self._connect)
            self.pane = ui.column().classes("w-full flex-1 min-h-0 gap-4")

        desktop.views.add(self._render)
        ui.context.client.on_delete(lambda: desktop.views.discard(self._render))
        self._render()

    def _build_chat(self, chat: _Conversation) -> None:
        self.pane.clear()
        with self.pane:
            with ui.row().classes("w-full items-center justify-between gap-2"):
                ui.label(f"{chat.directory} · {chat.profile} · {chat.mode}").classes(
                    "text-sm text-slate-600 break-all"
                )
                self.close_button = ui.button(
                    "Закрыть сессию", on_click=partial(self._close, chat)
                ).props("flat")
            self.status = ui.label().classes("text-sm text-slate-700")
            with ui.scroll_area().classes("w-full flex-1 min-h-0") as self.scroll:
                self.timeline = ui.column().classes("w-full gap-3 pr-3")
            with ui.row().classes("w-full items-end no-wrap gap-2") as self.editor:
                self.prompt = (
                    ui.textarea("Сообщение агенту")
                    .classes("grow")
                    .props("outlined autogrow")
                )
                self.prompt.on("keydown.enter.exact.prevent", partial(self._send, chat))
                self.send_button = ui.button(
                    "Отправить", on_click=partial(self._send, chat)
                )
            with ui.row().classes("w-full justify-end gap-2"):
                self.resume_button = ui.button(
                    "Возобновить поток", on_click=partial(self._resume, chat)
                ).props("flat")
                self.cancel_button = ui.button(
                    "Отменить запуск", on_click=partial(self._cancel, chat)
                ).props("flat")

    def _connect(self) -> None:
        index = self.directory.value
        profile = self.profile.value.strip()
        mode = self.mode.value
        if type(index) is not int or not 0 <= index < len(self.desktop.directories):
            ui.notify("Выберите папку из списка.", type="warning")
            return
        if not profile or mode not in {"ro", "rw"}:
            ui.notify("Укажите профиль и режим.", type="warning")
            return
        self.desktop.connect(self.desktop.directories[index], profile, mode)

    def _render(self) -> None:
        chat = self.desktop.conversation
        self.setup.set_visibility(self.desktop.can_connect)
        self.pane.set_visibility(chat is not None)
        if chat is None:
            return
        if chat is not self.displayed:
            # Запоздалое событие старой страницы не должно затронуть новую сессию.
            self.displayed = chat
            self.rendered = 0
            self._build_chat(chat)
        self.status.set_text(chat.status)
        active = chat.state not in {"disconnected", "cleanup_failed"}
        self.editor.set_visibility(active)
        self.prompt.set_enabled(chat.state == "ready")
        self.send_button.set_enabled(chat.state == "ready")
        self.close_button.set_visibility(active)
        self.close_button.set_enabled(chat.state != "disconnecting")
        self.resume_button.set_visibility(chat.state == "paused")
        self.cancel_button.set_visibility(chat.state in {"running", "paused"})
        if len(chat.entries) > self.rendered:
            with self.timeline:
                for kind, text in chat.entries[self.rendered :]:
                    if kind == "log":
                        ui.label(text).classes(
                            "text-xs text-slate-600 break-words max-w-full"
                        )
                    else:
                        user = kind == "user"
                        ui.chat_message(
                            text, name="Вы" if user else "Агент", sent=user
                        ).classes("w-full whitespace-pre-wrap break-words")
            self.rendered = len(chat.entries)
            self.scroll.scroll_to(percent=1.0)

    def _send(self, chat: _Conversation) -> None:
        if self.desktop.conversation is not chat or chat.state != "ready":
            return
        prompt = self.prompt.value
        if not prompt.strip():
            return
        self.prompt.value = ""
        chat.entries.append(("user", prompt))
        self._start_action(
            chat, "running", "Агент выполняет запрос…", chat.controller.send(prompt)
        )

    def _resume(self, chat: _Conversation) -> None:
        if self.desktop.conversation is chat and chat.state == "paused":
            self._start_action(
                chat, "running", "Возобновление потока…", chat.controller.watch()
            )

    def _cancel(self, chat: _Conversation) -> None:
        if self.desktop.conversation is chat and chat.state in {
            "running",
            "paused",
        }:
            background_tasks.create(chat.controller.cancel())

    def _close(self, chat: _Conversation) -> None:
        if self.desktop.conversation is chat and chat.state not in {
            "disconnected",
            "cleanup_failed",
            "disconnecting",
        }:
            self._start_action(
                chat, "disconnecting", "Закрытие сессии…", chat.controller.disconnect()
            )

    def _start_action(
        self,
        chat: _Conversation,
        state: str,
        status: str,
        action: Coroutine[Any, Any, None],
    ) -> None:
        chat.state, chat.status = state, status
        self.desktop.update()
        background_tasks.create(action)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", default="http://127.0.0.1:8080")
    parser.add_argument(
        "--directory",
        type=Path,
        action="append",
        required=True,
        help="Разрешённая локальная папка. Флаг можно повторять.",
    )
    parser.add_argument(
        "--profile", default="api", help="Профиль при открытии новой сессии"
    )
    args = parser.parse_args()
    token = os.environ.get("CLIENT_TOKEN", "")
    try:
        MountedClient(args.gateway, token)
        directories = tuple(
            dict.fromkeys(
                path.expanduser().resolve(strict=True) for path in args.directory
            )
        )
    except (OSError, ValueError) as error:
        parser.error(str(error))
    if any(not directory.is_dir() for directory in directories):
        parser.error("--directory должен указывать на папку")

    desktop = _WebClient(args.gateway, token, directories, args.profile)
    app.add_middleware(_LoopbackOnly, port=UI_PORT)
    app.on_shutdown(desktop.close)
    with suppress(KeyboardInterrupt):
        ui.run(
            lambda: _ChatPage(desktop),
            title="eval-stand-for-agents",
            language="ru",
            host=UI_HOST,
            port=UI_PORT,
            reload=False,
            show_welcome_message=False,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

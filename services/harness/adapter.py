"""Адаптер штатного агентного цикла Codex 0.159.3."""

import asyncio
import hashlib
import json
import time
from pathlib import Path

from contracts.tool_evidence import (
    AGENT_COMMAND_SOURCES,
    CommandEvidenceRule,
    matches_command,
)
from services.common.processes import session_members, stop_session
from services.harness.rpc import Rpc, RpcError
from services.harness.settings import CODEX_EXECUTABLE, reasoning_effort

EARLY_EVENT_LIMIT = 256
EARLY_EVENT_BYTES = 524_288
TRANSCRIPT_SAVE_WARNING = "Failed to save the conversation transcript;"


class AttemptCancelled(RuntimeError):
    """Отмена до отправки следующей операции агентного цикла."""


class Adapter:
    def __init__(
        self,
        binary: str = CODEX_EXECUTABLE,
        secrets: tuple[str, ...] = (),
        *,
        resume_thread_id: str | None = None,
        command_evidence_rule: CommandEvidenceRule | None = None,
    ) -> None:
        if resume_thread_id is not None and (
            not isinstance(resume_thread_id, str) or not resume_thread_id
        ):
            raise ValueError("Недопустимый thread для продолжения")
        self.binary = binary
        self.secrets = tuple(value for value in secrets if value)
        self.resume_thread_id = resume_thread_id
        self.command_evidence_rule = command_evidence_rule
        self.messages: list[dict[str, str]] = []
        self.message_bytes = 0
        self.process: asyncio.subprocess.Process | None = None
        self.rpc: Rpc | None = None
        self.thread_id: str | None = resume_thread_id
        self.turn_id: str | None = None
        self._early_events: list[dict] | None = None
        self._early_event_bytes = 0
        self._events_closed = False
        self._rollout_failed = False
        self.finished = asyncio.Event()
        self.events: list[dict] = []
        self.evidence_bytes = 0
        self.evidence_complete = True
        self.execution_status = "transport_error"
        self.tool_started: dict[str, float] = {}
        self.cancel_requested = asyncio.Event()
        self.released = False
        self.continuation_safe = False

    async def on_event(self, message: dict) -> None:
        method = message.get("method")
        params = message.get("params", {})
        if (
            not isinstance(params, dict)
            or self.thread_id is None
            or params.get("threadId") != self.thread_id
        ):
            return
        if method == "warning":
            warning = params.get("message")
            if (
                (self._early_events is not None or self.turn_id is not None)
                and isinstance(warning, str)
                and warning.startswith(TRANSCRIPT_SAVE_WARNING)
            ):
                # При ошибке flush Codex может всё равно завершить turn.
                self._rollout_failed = True
            return
        if (
            method not in {"turn/completed", "item/started", "item/completed"}
            or self._events_closed
            or self.finished.is_set()
        ):
            return
        if method == "turn/completed":
            terminal = params.get("turn")
            native_turn = terminal.get("id") if isinstance(terminal, dict) else None
        else:
            native_turn = params.get("turnId")
        if not isinstance(native_turn, str) or not native_turn:
            return
        if self._early_events is not None:
            # Codex может прислать события до ответа на turn/start.
            size = len(json.dumps(message))
            if (
                len(self._early_events) >= EARLY_EVENT_LIMIT
                or self._early_event_bytes + size > EARLY_EVENT_BYTES
            ):
                raise RpcError("Превышен предел событий до подтверждения turn")
            self._early_events.append(message)
            self._early_event_bytes += size
            return
        if native_turn != self.turn_id:
            return
        if method == "turn/completed":
            status = params.get("turn", {}).get("status")
            self.execution_status = {
                "completed": "success",
                "interrupted": "cancelled",
                "failed": "provider_error",
            }.get(status, "transport_error")
            self.finished.set()
        if method not in {"item/started", "item/completed"}:
            return
        item = params.get("item", {})
        kind = item.get("type")
        if kind == "agentMessage" and method == "item/completed":
            self._record_message(item)
        if kind not in {"commandExecution", "fileChange"}:
            return
        item_id = item.get("id")
        if not isinstance(item_id, str) or not item_id:
            self.evidence_complete = False
            return
        # В Codex идентификатор команды может происходить из call_id модели.
        item_id = self._item_digest(item_id)
        if method == "item/started":
            if len(self.tool_started) >= 256:
                self.evidence_complete = False
            else:
                self.tool_started[item_id] = time.monotonic()
        else:
            self.tool_started.pop(item_id, None)
        event = {
            "type": kind,
            "phase": method.split("/")[1],
            "thread_id": params.get("threadId"),
            "turn_id": params.get("turnId"),
            "item_id": item_id,
        }
        rule = self.command_evidence_rule
        if (
            kind == "commandExecution"
            and rule is not None
            and item.get("cwd") == rule.cwd
        ):
            source = item.get("source")
            if source in AGENT_COMMAND_SOURCES and matches_command(
                item.get("command"), rule.command
            ):
                event.update(command_kind=rule.command_kind, source=source)
        if method == "item/completed" and kind == "commandExecution":
            exit_code = item.get("exitCode")
            event["exit_code"] = exit_code if type(exit_code) is int else None
        if method == "item/completed" and kind == "fileChange":
            status = item.get("status")
            if status in {"completed", "failed", "declined"}:
                event["status"] = "completed" if status == "completed" else "failed"
        size = len(json.dumps(event))
        if (
            len(self.events) >= 256
            or size > 16384
            or self.evidence_bytes + size > 524288
        ):
            self.evidence_complete = False
        else:
            self.events.append(event)
            self.evidence_bytes += size

    def _record_message(self, item: dict) -> None:
        text, item_id = item.get("text"), item.get("id")
        if (
            not isinstance(text, str)
            or not isinstance(item_id, str)
            or not 0 < len(item_id) <= 128
            or len(self.messages) >= 16
            or self.message_bytes >= 65536
        ):
            return
        item_id = self._item_digest(item_id)
        if any(message["item_id"] == item_id for message in self.messages):
            return
        text = self._redact(text)
        remaining = 65536 - self.message_bytes
        data = text.encode("utf-8", errors="replace")[:remaining]
        self.messages.append(
            {"item_id": item_id, "text": data.decode("utf-8", errors="ignore")}
        )
        self.message_bytes += len(data)

    @staticmethod
    def _item_digest(item_id: str) -> str:
        return hashlib.sha256(item_id.encode("utf-8", errors="replace")).hexdigest()

    def _redact(self, text: str) -> str:
        for secret in self.secrets:
            text = text.replace(secret, "[REDACTED]")
        return text

    async def run(
        self, prompt: str, model: str, home: Path, env: dict, timeout: int
    ) -> dict:
        if self.cancel_requested.is_set():
            self.execution_status = "cancelled"
            self.released = True
            self.continuation_safe = True
            return self.snapshot()
        try:
            self.process = await asyncio.create_subprocess_exec(
                self.binary,
                "app-server",
                "--listen",
                "stdio://",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                start_new_session=True,
                cwd=home,
                env=env,
                limit=2_000_000,
            )
        except (OSError, ValueError, asyncio.TimeoutError):
            self.released = True
            self.evidence_complete = False
            return self.snapshot()
        assert self.process.stdout and self.process.stdin
        self.rpc = Rpc(self.process.stdout, self.process.stdin, self.on_event)
        reader = asyncio.create_task(self.rpc.read())
        tasks = [reader]
        cancelled_before_turn = False
        try:
            async with asyncio.timeout(timeout):
                self._check_cancelled()
                await self._initialize(prompt, model)
                tasks.extend(
                    (
                        asyncio.create_task(self.finished.wait()),
                        asyncio.create_task(self._watch_tools()),
                    )
                )
                tasks.append(asyncio.create_task(self._interrupt_on_cancel()))
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
        except AttemptCancelled:
            self.execution_status = "cancelled"
            self.thread_id = self.resume_thread_id
            cancelled_before_turn = True
        except asyncio.TimeoutError:
            self.execution_status = "timeout"
        except (RpcError, OSError, ValueError):
            self.execution_status = "transport_error"
            self.evidence_complete = False
        finally:
            try:
                # Канал ещё читается для остановки app-server, но события
                # после дедлайна не изменяют принятый итог.
                self._events_closed = True
                graceful = await self._close_app_server(self.process)
                self.released = graceful or await stop_session(self.process)
                if graceful:
                    # Считать решение после всех предупреждений из stdout.
                    drained, _ = await asyncio.wait({reader}, timeout=1)
                    self.continuation_safe = (
                        reader in drained
                        and self.process.stdout.at_eof()
                        and not self._rollout_failed
                        and (
                            cancelled_before_turn
                            or (
                                self.finished.is_set()
                                and self.execution_status in {"success", "cancelled"}
                            )
                        )
                    )
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        return self.snapshot()

    @staticmethod
    async def _close_app_server(process: asyncio.subprocess.Process) -> bool:
        assert process.stdin
        try:
            process.stdin.close()
            async with asyncio.timeout(5):
                if await process.wait() != 0:
                    return False
                while await session_members(process.pid):
                    await asyncio.sleep(0.05)
        except (OSError, TimeoutError):
            return False
        return True

    def snapshot(self) -> dict:
        return {
            "execution_status": self.execution_status,
            "released": self.released,
            "thread_id": self.thread_id,
            "turn_id": self.turn_id,
            "events": self.events,
            "evidence_complete": self.evidence_complete and not self.tool_started,
            "messages": self.messages,
            "continuation_safe": self.continuation_safe,
        }

    async def _initialize(self, prompt: str, model: str) -> None:
        assert self.rpc
        self._check_cancelled()
        await self.rpc.call(
            "initialize",
            {
                "clientInfo": {"name": "eval-stand", "version": "0.1.0"},
                "capabilities": {"experimentalApi": True},
            },
        )
        await self.rpc.send({"method": "initialized", "params": {}})
        self._check_cancelled()
        environments = [{"environmentId": "sandbox", "cwd": "/work"}]
        routing = {
            "model": model,
            "modelProvider": "stand",
            "approvalPolicy": "never",
            "cwd": "/work",
            "environments": environments,
        }
        if self.resume_thread_id is None:
            response = await self.rpc.call(
                "thread/start",
                {
                    **routing,
                    "ephemeral": False,
                    "allowProviderModelFallback": False,
                },
            )
        else:
            response = await self.rpc.call(
                "thread/resume",
                {**routing, "threadId": self.resume_thread_id, "excludeTurns": True},
            )
        thread_id = response["thread"]["id"]
        if (
            not isinstance(thread_id, str)
            or not thread_id
            or (
                self.resume_thread_id is not None and thread_id != self.resume_thread_id
            )
        ):
            raise RpcError("Идентификатор thread не подтверждён")
        self.thread_id = thread_id
        self._check_cancelled()
        self._early_events = []
        try:
            response = await self.rpc.call(
                "turn/start",
                {
                    "threadId": self.thread_id,
                    "input": [{"type": "text", "text": prompt}],
                    "model": model,
                    "effort": reasoning_effort(model),
                    "approvalPolicy": "never",
                    "sandboxPolicy": {
                        "type": "externalSandbox",
                        "networkAccess": "restricted",
                    },
                    "environments": environments,
                },
            )
            turn_id = response["turn"]["id"]
            if not isinstance(turn_id, str) or not turn_id:
                raise RpcError("Идентификатор turn не подтверждён")
            self.turn_id = turn_id
            early_events = self._early_events
        finally:
            self._early_events = None
            self._early_event_bytes = 0
        for message in early_events or ():
            await self.on_event(message)

    def _check_cancelled(self) -> None:
        if self.cancel_requested.is_set():
            raise AttemptCancelled("cancelled")

    async def _watch_tools(self) -> None:
        while True:
            await asyncio.sleep(0.1)
            if any(
                time.monotonic() - start > 120 for start in self.tool_started.values()
            ):
                raise asyncio.TimeoutError("Истёк срок инструмента")

    async def _interrupt_on_cancel(self) -> None:
        await self.cancel_requested.wait()
        if self._events_closed or self.finished.is_set():
            return
        assert self.rpc and self.thread_id and self.turn_id
        try:
            async with asyncio.timeout(8):
                await self.rpc.call(
                    "turn/interrupt",
                    {"threadId": self.thread_id, "turnId": self.turn_id},
                )
                await self.finished.wait()
        except (RpcError, OSError, TimeoutError) as error:
            if not self.finished.is_set():
                raise RpcError("Остановка нативного turn не подтверждена") from error

    async def cancel(self) -> None:
        self.cancel_requested.set()

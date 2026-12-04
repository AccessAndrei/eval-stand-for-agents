"""Запуски на уже смонтированном /work и ограниченный буфер клиентских событий."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import secrets
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from aiohttp import web

from contracts import ContractError
from contracts.mounted import validate_mounted
from contracts.validation import validate_provider_snapshot
from services.common.storage import StorageBudgetExceeded, encode, sync_directory

from .clients import RemoteError
from .runtime import IO_ERRORS, Runtime
from .store import now

if TYPE_CHECKING:
    from .sessions import MountedSession, MountedSessions

COMMAND_FIELDS = (
    "type",
    "phase",
    "thread_id",
    "turn_id",
    "item_id",
    "exit_code",
    "command_kind",
    "source",
)
MIN_FINAL_RESERVE = 256 * 1024
RUN_RESERVE_NAME = re.compile(
    r"mount-v1-([0-9a-f]{32})-([0-9a-f]{32})(-status)?\.reserve"
)
MAX_EVENTS = 128
MAX_RECENT_RUNS = 16
RUN_STOP_TIMEOUT = 50
CANCEL_GRACE = 18
LOGGER = logging.getLogger(__name__)


def command_events(snapshot: dict) -> list[dict]:
    """Оставить в клиентском стриме и доказательствах только метаданные команд."""
    return [
        {field: item[field] for field in COMMAND_FIELDS if field in item}
        for item in snapshot.get("events", [])[:256]
    ]


@dataclass
class EventLog:
    events: deque[dict] = field(default_factory=lambda: deque(maxlen=MAX_EVENTS))
    seen: set[tuple] = field(default_factory=set)
    seq: int = 0
    save_cursor: Callable[[int], None] | None = None
    trace_tools: Callable[[list[dict]], None] | None = None

    def publish(self, kind: str, **data: Any) -> None:
        if kind != "result" and self.save_cursor is not None:
            self.save_cursor(self.seq + 1)
        self.seq += 1
        self.events.append({"seq": self.seq, "type": kind, **data})

    def update(self, snapshot: dict) -> None:
        for item in snapshot.get("messages", [])[:64]:
            text = item.get("text")
            key = ("message", item.get("item_id"))
            if key not in self.seen and isinstance(text, str):
                self.seen.add(key)
                self.publish("message", text=text[:4096])
        new_tools = []
        for event in command_events(snapshot):
            key = ("tool", event.get("item_id"), event.get("type"), event.get("phase"))
            if key not in self.seen and event.get("type") in {
                "commandExecution",
                "fileChange",
            }:
                self.seen.add(key)
                self.publish("tool", tool=event)
                new_tools.append(event)
        if new_tools and self.trace_tools is not None:
            self.trace_tools(new_tools)


class MountedRuns:
    def __init__(self, runtime: Runtime, sessions: MountedSessions) -> None:
        self.runtime = runtime
        self.sessions = sessions
        self.root = runtime.store.path / ".mounted-runs"
        self.root.mkdir(exist_ok=True, mode=0o700)
        if self.root.is_symlink():
            raise OSError("Каталог запусков должен находиться в томе Gateway")
        sync_directory(self.root.parent)
        self.logs: OrderedDict[tuple[str, str], EventLog] = OrderedDict()
        self.active: dict[str, tuple[str, asyncio.Task[None]]] = {}
        self.cancelled: set[tuple[str, str]] = set()
        # Значение показывает, инициировала ли потеря монтирования отмену.
        self.mount_losses: dict[tuple[str, str], bool] = {}
        self.unsafe_sessions: dict[str, str | None] = {}

    def workspace_lost(self, session_id: str) -> None:
        if active := self.active.get(session_id):
            key = (session_id, active[0])
            self.mount_losses.setdefault(key, key not in self.cancelled)
            self.cancelled.add(key)

    async def stop_session(self, session_id: str) -> bool:
        active = self.active.get(session_id)
        if active is None:
            try:
                for record in self._session_runs(session_id):
                    if record["result"] is None:
                        await self._interrupt(record)
            except IO_ERRORS:
                return False
            return True
        run_id, task = active
        self.cancelled.add((session_id, run_id))
        try:
            async with asyncio.timeout(RUN_STOP_TIMEOUT):
                await asyncio.shield(task)
        except IO_ERRORS:
            return False
        return self._receipt(session_id, run_id)["result"] is not None

    def ensure_no_active_run(self, session_id: str) -> None:
        active = self.active.get(session_id)
        if active is not None and not active[1].done():
            raise web.HTTPConflict(text="run_active")

    def _session_runs(self, session_id: str) -> Iterator[dict]:
        for path in self.root.glob("*/receipt.json"):
            record = self._receipt(session_id, path.parent.name)
            if record is not None:
                yield record

    def _require_prior_clearance(self, session_id: str) -> None:
        if any(
            not previous["result"]
            or previous["result"].get("continuation_ready") is not True
            for previous in self._session_runs(session_id)
        ):
            raise web.HTTPConflict(text="previous_run_unconfirmed")

    async def dispose_context(self, session_id: str) -> bool:
        context_present = False
        closed = True
        for previous in self._session_runs(session_id):
            context_present = True
            if (previous["result"] or {}).get("proxy_closed") is not True:
                closure = self._result(previous)
                await self._close_proxy(previous, closure)
                closed = closed and closure["proxy_closed"]
        if not context_present:
            return True
        reply = await self.runtime.harness.request(
            "DELETE", f"/v1/sessions/{session_id}", timeout=10
        )
        if not closed or reply.get("cleanup_status") != "success":
            return False
        for key in tuple(self.logs):
            if key[0] == session_id:
                del self.logs[key]
        return True

    def _receipt(self, session_id: str, run_id: str) -> dict | None:
        directory = self.root / run_id
        path = directory / "receipt.json"
        if not path.exists():
            return None
        record = json.loads(path.read_text())
        if record["session_id"] != session_id:
            return None
        terminal = directory / "result.json"
        record["result"] = (
            json.loads(terminal.read_text()) if terminal.exists() else None
        )
        return record

    @staticmethod
    def _public(record: dict) -> dict:
        keys = ("version", "session_id", "run_id", "task_id", "result")
        return {
            **{key: record[key] for key in keys},
            "state": "terminal" if record["result"] is not None else "running",
        }

    def _save_cursor(self, record: dict, seq: int) -> None:
        disk = self.runtime.store.disk
        disk.write_reserved(
            disk.root / record["reserve"],
            self.root / record["run_id"] / "cursor.json",
            {"last_seq": seq},
        )

    def _trace(
        self,
        record: dict,
        operation: str,
        *,
        outcome: str,
        started: float | None = None,
        tokens: dict | None = None,
    ) -> None:
        self.runtime.trace.record(
            record["session_id"],
            operation,
            run_id=record["run_id"],
            task_id=record.get("task_id"),
            started=started,
            outcome=outcome,
            tokens=tokens,
        )

    @contextmanager
    def _trace_start(self, record: dict, operation: str) -> Iterator[None]:
        started = time.monotonic()
        outcome = "failed"
        try:
            yield
        except TimeoutError:
            outcome = "timeout"
            raise
        except RemoteError as error:
            if error.status == 507:
                outcome = "storage_budget_exceeded"
            raise
        else:
            outcome = "success"
        finally:
            self._trace(record, operation, started=started, outcome=outcome)

    def _trace_tools(
        self,
        record: dict,
        events: list[dict],
        tool_starts: dict[tuple[str, str], float],
    ) -> None:
        outcomes = []
        observed_at = time.monotonic()
        for event in events:
            tool_id = event.get("item_id")
            if not isinstance(tool_id, str) or not tool_id:
                continue
            command = event["type"] == "commandExecution"
            operation = "tool_command" if command else "tool_file_change"
            key = (operation, tool_id)
            phase = event.get("phase")
            if phase == "started":
                tool_starts[key] = observed_at
                outcomes.append((operation, "started", tool_id, None))
                continue
            if phase != "completed":
                continue
            started = tool_starts.pop(key, None)
            if not command:
                outcome = "completed"
            elif type(exit_code := event.get("exit_code")) is not int:
                outcome = "unknown"
            else:
                outcome = "success" if exit_code == 0 else "command_error"
            duration_start = started if started != observed_at else None
            outcomes.append((operation, outcome, tool_id, duration_start))
        self.runtime.trace.record_tools(
            record["session_id"],
            run_id=record["run_id"],
            task_id=record["task_id"],
            outcomes=outcomes,
        )

    def _open(self, session: MountedSession, body: dict, fingerprint: str) -> dict:
        session_id, run_id = session.session_id, body["run_id"]
        disk = self.runtime.store.disk
        directory = self.root / run_id
        if directory.exists():
            raise web.HTTPConflict(text="run_conflict")
        key = f"mount-v1-{session_id}-{run_id}"
        reserve = disk.reserve(key + "-status", 4096)
        final = None
        path = directory / "receipt.json"
        try:
            final = disk.reserve(key, MIN_FINAL_RESERVE)
            self.runtime.trace.reserve(session_id, run_id)
            sync_directory(disk.root)
            directory.mkdir(mode=0o700)
            sync_directory(self.root)
            receipt = {
                "version": "v1",
                "session_id": session_id,
                "run_id": run_id,
                "task_id": body.get("task_id"),
                "started_at": now(),
                "profile": session.profile,
                "profile_snapshot": dict(session.profile_snapshot),
                "handle": session.manager_handle,
                "proxy_ref": secrets.token_hex(24),
                "fingerprint": fingerprint,
                "reserve": final.name,
            }
            disk.write_reserved(reserve, path, receipt)
        except (OSError, StorageBudgetExceeded):
            if not path.exists():
                if directory.exists():
                    (directory / "receipt.json.pending").unlink(missing_ok=True)
                    directory.rmdir()
                    sync_directory(self.root)
                self.runtime.trace.release(session_id, run_id)
                if final is not None:
                    final.unlink(missing_ok=True)
            reserve.unlink(missing_ok=True)
            raise
        reserve.unlink(missing_ok=True)
        return {**receipt, "result": None}

    async def start(self, request: web.Request) -> web.Response:
        started = time.monotonic()
        async with self.sessions.locked(request) as session:
            body = await request.json()
            validate_mounted("run_start", body)
            if not body["prompt"].strip():
                raise web.HTTPBadRequest(text="empty_prompt")
            fingerprint = hashlib.sha256(encode(body)).hexdigest()
            run_id = body["run_id"]
            record = self._receipt(session.session_id, run_id)
            if record is not None:
                if record["fingerprint"] != fingerprint:
                    raise web.HTTPConflict(text="run_conflict")
                return web.json_response(self._public(record))
            if session.state != "ready" or not session.manager_handle:
                raise web.HTTPConflict(text="workspace_not_ready")
            self.ensure_no_active_run(session.session_id)
            self._require_prior_clearance(session.session_id)
            try:
                validate_provider_snapshot(session.profile_snapshot, session.profile)
            except ContractError:
                return web.json_response(
                    {"version": "v1", "error": "profile_incompatible"}, status=409
                )
            try:
                record = self._open(session, body, fingerprint)
            except StorageBudgetExceeded:
                return web.json_response(
                    {"error": "storage_budget_exceeded"}, status=507
                )
            self._trace(record, "run_start", started=started, outcome="started")
            tool_starts: dict[tuple[str, str], float] = {}
            queue = EventLog(
                save_cursor=lambda seq: self._save_cursor(record, seq),
                trace_tools=lambda tools: self._trace_tools(record, tools, tool_starts),
            )
            self.logs[(session.session_id, run_id)] = queue
            if len(self.logs) > MAX_RECENT_RUNS:
                for key in tuple(self.logs):
                    if key[0] not in self.active and key[1] != run_id:
                        del self.logs[key]
                        break
            task = asyncio.create_task(self._execute(record, body, queue))
            self.active[session.session_id] = (run_id, task)
            task.add_done_callback(
                lambda completed: self._finish_task(session.session_id, completed)
            )
        return web.json_response(self._public(record), status=202)

    def _finish_task(self, session_id: str, task: asyncio.Task[None]) -> None:
        if task.cancelled() or task.exception() is not None:
            LOGGER.error("Не удалось сохранить итог смонтированного запуска")
            self.unsafe_sessions.setdefault(session_id, None)
        active = self.active.get(session_id)
        if active is not None and active[1] is task:
            del self.active[session_id]

    def _known(self, request: web.Request) -> tuple[tuple[str, str], dict]:
        session = self.sessions.owned(request)
        run_id = request.match_info["run_id"]
        validate_mounted("id", run_id)
        record = self._receipt(session.session_id, run_id)
        if record is None:
            raise web.HTTPNotFound()
        return (session.session_id, run_id), record

    async def status(self, request: web.Request) -> web.Response:
        _, record = self._known(request)
        return web.json_response(self._public(record))

    async def cancel(self, request: web.Request) -> web.Response:
        started = time.monotonic()
        key, record = self._known(request)
        if record["result"] is None and key not in self.cancelled:
            self.cancelled.add(key)
            self._trace(record, "run_cancel", started=started, outcome="started")
        return web.json_response(self._public(record))

    def _events_after(
        self, key: tuple[str, str], record: dict, after: int
    ) -> list[dict]:
        queue = self.logs.get(key)
        if queue is not None:
            items = list(queue.events)
        elif record["result"] is not None:
            result = record["result"]
            items = [{"seq": result["last_seq"], "type": "result", "result": result}]
        else:
            items = []
        return [item for item in items if item["seq"] > after]

    async def events(self, request: web.Request) -> web.StreamResponse:
        key, record = self._known(request)
        try:
            after = int(request.query.get("after", "0"))
        except ValueError:
            raise web.HTTPBadRequest(text="invalid_cursor") from None
        if after < 0:
            raise web.HTTPBadRequest(text="invalid_cursor")
        entries = self._events_after(key, record, after)
        if entries and entries[0]["seq"] != after + 1:
            return web.json_response(
                {
                    "error": "history_unavailable",
                    "earliest_seq": entries[0]["seq"],
                    "run_status": self._public(record),
                },
                status=409,
            )
        if record["result"] is not None and after >= record["result"]["last_seq"]:
            raise web.HTTPBadRequest(text="invalid_cursor")
        stream = web.StreamResponse(headers={"Content-Type": "application/x-ndjson"})
        await stream.prepare(request)
        try:
            async with asyncio.timeout(660):
                while True:
                    for entry in entries:
                        await stream.write(encode(entry) + b"\n")
                        after = entry["seq"]
                        if entry["type"] == "result":
                            return stream
                    if record["result"] is not None:
                        return stream
                    await asyncio.sleep(0.1)
                    record = self._receipt(*key)
                    entries = self._events_after(key, record, after)
                    if entries and entries[0]["seq"] != after + 1:
                        return stream
        except (ConnectionError, TimeoutError):
            pass
        return stream

    async def _execute(self, record: dict, request: dict, queue: EventLog) -> None:
        key = (record["session_id"], record["run_id"])
        runtime = self.runtime
        proxy_path = f"/v1/runs/{record['proxy_ref']}"
        manager_path = f"/v1/environments/{record['handle']}"
        harness_path = f"/v1/sessions/{key[0]}/runs/{key[1]}"
        identity = self._identity(record)
        control = {
            **identity,
            "project_id": runtime.project_id,
            "handle": record["handle"],
        }
        result = self._result(record)
        started = time.monotonic()
        stage = "sandbox"
        manager_requested = False
        proxy_requested = False
        native: dict = {}
        no_harness = {"harness_released": True, "native_continuation_safe": True}
        no_writers = {"collection_status": "complete", "writers_stopped": True}
        try:
            if key in self.cancelled:
                result.update(execution_status="cancelled", **no_harness, **no_writers)
                return
            manager_requested = True
            with self._trace_start(record, "sandbox_reserve"):
                await runtime.manager.request(
                    "POST",
                    manager_path + "/runs",
                    {**control, "timeout_s": request["timeout_s"]},
                )
            if key in self.cancelled:
                result.update(execution_status="cancelled", **no_harness)
                return
            stage = "provider"
            proxy_requested = True
            grant = await runtime.proxy.request(
                "POST", proxy_path, {**identity, "provider_profile": record["profile"]}
            )
            self._check_binding(identity, grant)
            if (
                grant.get("provider_snapshot") != record["profile_snapshot"]
                or grant.get("model") != result["model"]
            ):
                raise RemoteError(409, "profile_changed")
            if key in self.cancelled:
                result.update(execution_status="cancelled", **no_harness)
                return
            stage = "execution"
            with self._trace_start(record, "harness_start"):
                await runtime.harness.request(
                    "POST",
                    "/v1/runs",
                    {
                        "request": {
                            **identity,
                            "prompt": request["prompt"],
                            "timeout_s": request["timeout_s"],
                        },
                        "project_id": runtime.project_id,
                        "handle": record["handle"],
                        "proxy_url": runtime.proxy.url + proxy_path,
                        "inference_token": grant["inference_token"],
                        "model": result["model"],
                    },
                )
            native = await self._wait(
                harness_path, key, request["timeout_s"] + 90, queue
            )
            result["execution_status"] = native["execution_status"]
            result["harness_released"] = native.get("released") is True
            result["native_continuation_safe"] = native.get("continuation_safe") is True
            if not result["harness_released"]:
                runtime.error(result, "execution", "relay_shutdown_unconfirmed")
        except IO_ERRORS as error:
            if (
                stage == "sandbox"
                and isinstance(error, RemoteError)
                and error.status == 507
            ):
                manager_requested = False
                result.update(
                    execution_status="storage_budget_exceeded",
                    **no_harness,
                    **no_writers,
                )
                return
            if isinstance(error, TimeoutError):
                code = "timeout"
            elif stage == "provider":
                code = "provider_error"
            elif stage == "sandbox" and isinstance(error, RemoteError):
                code = "sandbox_error"
            else:
                code = "transport_error"
            result["execution_status"] = code
            runtime.error(result, stage, code)
            if isinstance(error, RemoteError) and error.code != code:
                runtime.error(result, stage, error.code)
            if stage == "execution":
                try:
                    await runtime.harness.request(
                        "POST", harness_path + "/cancel", timeout=5
                    )
                except IO_ERRORS:
                    runtime.error(result, "execution", "cancel_unconfirmed")
        finally:
            if manager_requested:
                await self._collect(record, result)
            if proxy_requested:
                await self._close_proxy(record, result)
            else:
                result["proxy_closed"] = True
            collection_reported_loss = any(
                error["code"] == "workspace_mount_lost" for error in result["errors"]
            )
            mount_cancelled = self.mount_losses.get(key)
            if mount_cancelled is not None or collection_reported_loss:
                result["collection_status"] = "incomplete"
                if mount_cancelled and result["execution_status"] == "cancelled":
                    result["execution_status"] = "transport_error"
                if not collection_reported_loss:
                    runtime.error(result, "collection", "workspace_mount_lost")
            if native:
                result["evidence"] = {
                    **identity,
                    "codex_version": native.get("codex_version"),
                    "thread_id": native.get("thread_id"),
                    "turn_id": native.get("turn_id"),
                    "events": command_events(native),
                }
                if (
                    record["task_id"] == "B5.1"
                    and native.get("evidence_complete") is True
                ):
                    result["evidence_status"] = "complete"
            if result["execution_status"] != "success" and not any(
                error["code"] == result["execution_status"]
                for error in result["errors"]
            ):
                runtime.error(result, "execution", result["execution_status"])
            result["continuation_ready"] = (
                result["harness_released"]
                and result["native_continuation_safe"]
                and result["proxy_closed"]
                and result["writers_stopped"]
                and result["collection_status"] == "complete"
                and result["execution_status"]
                in {
                    "success",
                    "cancelled",
                    "budget_exceeded",
                    "storage_budget_exceeded",
                }
            )
            self._finish(record, result, time.monotonic() - started, queue)
            self._track_unsafe_result(result)
            self.cancelled.discard(key)
            self.mount_losses.pop(key, None)

    def _track_unsafe_result(self, result: dict) -> None:
        if result.get("continuation_ready") is not True:
            session_id = result["session_id"]
            if any(
                error["code"] == "workspace_mount_lost" for error in result["errors"]
            ):
                self.unsafe_sessions[session_id] = "mount_lost"
            else:
                self.unsafe_sessions.setdefault(session_id, None)

    @staticmethod
    def _identity(record: dict) -> dict:
        return {key: record[key] for key in ("version", "session_id", "run_id")}

    def _result(self, record: dict) -> dict:
        snapshot = record.get("profile_snapshot")
        return {
            **self._identity(record),
            "trace_id": record["run_id"],
            "task_id": record["task_id"],
            "provider_profile": record["profile"],
            "model": snapshot["model"] if snapshot is not None else None,
            "provider_snapshot": snapshot,
            "execution_status": "interrupted",
            "collection_status": "not_started",
            "writers_stopped": False,
            "harness_released": False,
            "native_continuation_safe": False,
            "proxy_closed": False,
            "continuation_ready": False,
            "evidence_status": "incomplete"
            if record["task_id"] == "B5.1"
            else "not_required",
            "evidence": None,
            "errors": [],
            "tokens": self.runtime.unknown_tokens(
                {"provider_snapshot": snapshot}, "not_started"
            ),
            "provenance": self.runtime.provenance,
            "started_at": record.get("started_at", now()),
        }

    async def _collect(self, record: dict, result: dict) -> None:
        started = time.monotonic()
        identity = self._identity(record)
        handle = record["handle"]
        control = {**identity, "project_id": self.runtime.project_id, "handle": handle}
        result["collection_status"] = "incomplete"
        outcome = "incomplete"
        try:
            collection = await self.runtime.manager.request(
                "POST", f"/v1/environments/{handle}/collect", control, 55
            )
            validate_mounted("manager_collection", collection)
            if any(collection.get(field) != value for field, value in identity.items()):
                raise ValueError("collection_identity_mismatch")
            result.update(
                writers_stopped=collection["writers_stopped"],
                collection_status=collection["collection_status"],
            )
            outcome = collection["collection_status"]
            for error in collection["errors"]:
                code = error.get("code")
                if code in {"transport_error", "timeout"}:
                    if result["execution_status"] == "success":
                        result["execution_status"] = code
                    self.runtime.error(result, "execution", code)
                elif code in {"workspace_mount_lost", "writers_unconfirmed"}:
                    self.runtime.error(result, "collection", code)
        except IO_ERRORS as error:
            if isinstance(error, TimeoutError):
                outcome = "timeout"
            self.runtime.error(result, "collection", "collection_unconfirmed")
        finally:
            self._trace(record, "sandbox_collect", started=started, outcome=outcome)

    async def _close_proxy(self, record: dict, result: dict) -> None:
        started = time.monotonic()
        try:
            tokens = await self.runtime.proxy.request(
                "POST", f"/v1/runs/{record['proxy_ref']}/close", timeout=15
            )
            self._check_binding(self._identity(record), tokens)
            if tokens["closed"] is not True:
                raise ValueError("proxy_close_unconfirmed")
            result["proxy_closed"] = True
            snapshot = record.get("profile_snapshot")
            if snapshot is not None and tokens.get("provider_snapshot") != snapshot:
                raise ValueError("proxy_profile_mismatch")
            result["tokens"] = tokens["tokens"]
            observed_model = tokens.get("observed_model")
            if observed_model is not None:
                result["observed_model"] = observed_model
            if tokens.get("error") in {"budget_exceeded", "auth_error"}:
                self.runtime.error(result, "provider", tokens["error"])
                if result["execution_status"] in {"success", "provider_error"}:
                    result["execution_status"] = tokens["error"]
            elif tokens.get("error") in {
                "model_version_changed",
                "invalid_provider_model",
            }:
                self.runtime.error(result, "provider", tokens["error"])
                if result["execution_status"] == "success":
                    result["execution_status"] = "provider_error"
        except IO_ERRORS as error:
            if isinstance(error, RemoteError) and error.code == "proxy_ref_fenced":
                result["proxy_closed"] = True
            else:
                result["tokens"] = self.runtime.unknown_tokens(
                    result, "token_accounting_unavailable"
                )
                self.runtime.error(result, "provider", "token_accounting_unavailable")
        finally:
            usage = result.get("tokens")
            known = isinstance(usage, dict) and type(usage.get("actual")) is int
            self._trace(
                record,
                "llm_usage",
                started=started,
                outcome="complete" if known else "unknown",
                tokens=usage if isinstance(usage, dict) else None,
            )

    @staticmethod
    def _check_binding(identity: dict, status: dict) -> None:
        if any(status.get(key) != value for key, value in identity.items()):
            raise ValueError("proxy_run_identity_mismatch")

    def _finish(
        self, record: dict, result: dict, duration: float, queue: EventLog
    ) -> None:
        result.update(finished_at=now(), duration_s=duration, last_seq=queue.seq + 1)
        validate_mounted("run_result", result)
        self.runtime.store.disk.finalize(
            self.runtime.store.path / record["reserve"],
            self.root / record["run_id"] / "result.json",
            result,
        )
        queue.trace_tools = None
        queue.publish("result", result=result)
        self._trace_result(result)

    def _trace_result(self, result: dict) -> None:
        if self.runtime.trace.record_result(result):
            self.runtime.trace.release(result["session_id"], result["run_id"])

    def _prune_unaccepted_runs(self) -> None:
        """Перед приёмом запросов удаляет только временное состояние без квитанции."""
        disk = self.runtime.store.disk
        with disk.locked():
            candidates: dict[str, list[Path]] = {}
            for reserve in disk.root.glob("mount-v1-*.reserve"):
                match = RUN_RESERVE_NAME.fullmatch(reserve.name)
                if match is not None and not reserve.is_symlink() and reserve.is_file():
                    candidates.setdefault(match[2], []).append(reserve)

            changed = False
            for run_id, reserves in candidates.items():
                directory = self.root / run_id
                if directory.is_symlink():
                    continue
                if directory.exists():
                    if not directory.is_dir():
                        continue
                    pending = directory / "receipt.json.pending"
                    entries = list(directory.iterdir())
                    if entries and (
                        entries != [pending]
                        or pending.is_symlink()
                        or not pending.is_file()
                    ):
                        continue
                    if entries:
                        pending.unlink()
                    directory.rmdir()
                # Отсутствие каталога тоже нужно закрепить перед удалением резервов.
                sync_directory(self.root)
                for reserve in reserves:
                    reserve.unlink()
                changed = True
            if changed:
                sync_directory(disk.root)

    async def recover(self, _: web.Application) -> None:
        self._prune_unaccepted_runs()
        pending = []
        for path in sorted(self.root.glob("*/receipt.json")):
            record = json.loads(path.read_text())
            self._release_status_reserve(path, record)
            terminal = path.parent / "result.json"
            if terminal.exists():
                result = json.loads(terminal.read_text())
                self._track_unsafe_result(result)
                self._trace_result(result)
            else:
                pending.append(record)
        async with asyncio.timeout(90):
            results = await asyncio.gather(
                *(self._interrupt(record) for record in pending)
            )
        for result in results:
            self._track_unsafe_result(result)
        self.sessions.start_watch(self)

    def _release_status_reserve(self, path: Path, record: dict) -> None:
        # После записи квитанции этот временный резерв больше не используется.
        if path.is_symlink() or path.parent.is_symlink():
            return
        final_name = record.get("reserve")
        match = (
            RUN_RESERVE_NAME.fullmatch(final_name)
            if isinstance(final_name, str)
            else None
        )
        if (
            match is None
            or match.groups() != (record.get("session_id"), path.parent.name, None)
            or record.get("run_id") != path.parent.name
        ):
            return
        disk = self.runtime.store.disk
        reserve = disk.root / f"{final_name.removesuffix('.reserve')}-status.reserve"
        with disk.locked():
            if not reserve.is_symlink() and reserve.is_file():
                reserve.unlink()
                sync_directory(disk.root)

    async def _interrupt(self, record: dict) -> dict:
        started = time.monotonic()
        result = self._result(record)
        self.runtime.error(result, "execution", "interrupted")
        try:
            endpoint = f"/v1/sessions/{record['session_id']}/runs/{record['run_id']}"
            native = await self.runtime.harness.request("GET", endpoint, timeout=8)
            if (
                native.get("session_id") != record["session_id"]
                or native.get("run_id") != record["run_id"]
            ):
                raise ValueError("harness_run_identity_mismatch")
            if not native["done"]:
                await self.runtime.harness.request(
                    "POST", endpoint + "/cancel", timeout=10
                )
            else:
                result["harness_released"] = native.get("released") is True
        except IO_ERRORS:
            self.runtime.error(result, "execution", "previous_turn_unconfirmed")
        await self._close_proxy(record, result)
        await self._collect(record, result)
        key = (record["session_id"], record["run_id"])
        queue = self.logs.get(key)
        if queue is None:
            cursor = self.root / record["run_id"] / "cursor.json"
            seq = json.loads(cursor.read_text())["last_seq"] if cursor.exists() else 0
            queue = EventLog(seq=seq)
        self._finish(record, result, time.monotonic() - started, queue)
        return result

    async def _wait(
        self, path: str, key: tuple[str, str], timeout: int, queue: EventLog
    ) -> dict:
        cancel_sent = False
        async with asyncio.timeout(timeout):
            while True:
                if key in self.cancelled and not cancel_sent:
                    cancel_deadline = asyncio.get_running_loop().time() + CANCEL_GRACE
                    await self.runtime.harness.request(
                        "POST", path + "/cancel", timeout=5
                    )
                    cancel_sent = True
                if cancel_sent and asyncio.get_running_loop().time() >= cancel_deadline:
                    raise TimeoutError
                snapshot = await self.runtime.harness.request("GET", path, timeout=5)
                if (snapshot.get("session_id"), snapshot.get("run_id")) != key:
                    raise ValueError("harness_run_identity_mismatch")
                queue.update(snapshot)
                if snapshot["done"]:
                    return snapshot
                await asyncio.sleep(0.1)

    async def shutdown(self, _: web.Application) -> None:
        await self.sessions.stop_watch()
        for session_id, (run_id, _) in self.active.items():
            self.cancelled.add((session_id, run_id))
        async with asyncio.timeout(90):
            await asyncio.gather(
                *(task for _, task in self.active.values()), return_exceptions=True
            )

    def routes(self) -> list[web.RouteDef]:
        prefix = "/v1/sessions/{session_id}/runs"
        return [
            web.post(prefix, self.start),
            web.get(prefix + "/{run_id}", self.status),
            web.get(prefix + "/{run_id}/events", self.events),
            web.post(prefix + "/{run_id}/cancel", self.cancel),
        ]

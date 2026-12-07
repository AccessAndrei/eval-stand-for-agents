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
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from aiohttp import web

from contracts import ContractError
from contracts.mounted import VERSION, validate_mounted
from contracts.tool_evidence import (
    AGENT_COMMAND_SOURCES,
    CommandEvidenceRule,
    is_command_kind,
)
from contracts.validation import validate_harness_provenance, validate_provider_snapshot
from services.common.http import read_json
from services.common.storage import StorageBudgetExceeded, encode, sync_directory

from .clients import RemoteError
from .runtime import IO_ERRORS, Runtime
from .sessions import SessionError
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
)
EVIDENCE_ID = re.compile(r"(?=.*[A-Za-z0-9])[A-Za-z0-9_.-]{1,128}")
MAX_NATIVE_EVENTS = 256
MIN_FINAL_RESERVE = 256 * 1024
RUN_RESERVE_NAME = re.compile(
    r"mount-v1-([0-9a-f]{32})-([0-9a-f]{32})(-status)?\.reserve"
)
MAX_EVENTS = 128
MAX_RECENT_RUNS = 16
RUN_STOP_TIMEOUT = 50
CANCEL_GRACE = 18
LOGGER = logging.getLogger(__name__)
PROXY_FAILURE_OUTCOMES = {
    "auth_error": "auth_error",
    "budget_exceeded": "budget_exceeded",
    "invalid_provider_model": "provider_error",
    "invalid_responses_request": "provider_error",
    "model_version_changed": "provider_error",
    "previous_response_id_unsupported": "provider_error",
    "provider_budget_violation": "provider_error",
    "provider_error": "provider_error",
    "transport_error": "transport_error",
    "upstream_generation_timeout": "timeout",
}


def _evidence_id(value: object) -> bool:
    return isinstance(value, str) and EVIDENCE_ID.fullmatch(value) is not None


def _command_claim(item: dict, snapshot: dict, kind: str) -> bool:
    return (
        item["command_kind"] == kind
        and item.get("type") == "commandExecution"
        and item.get("source") in AGENT_COMMAND_SOURCES
        and all(
            _evidence_id(snapshot.get(key)) and item.get(key) == snapshot[key]
            for key in ("thread_id", "turn_id")
        )
        and all(
            key not in item or item[key] == snapshot.get(key)
            for key in ("session_id", "run_id")
        )
    )


def command_events(
    snapshot: dict, evidence_kind: str | None
) -> tuple[list[dict], bool]:
    """Проецировать метаданные и проверить заявленные пары доказательств."""
    raw = snapshot.get("events", [])
    if not isinstance(raw, list):
        return [], False
    events = []
    started: dict[str, str] = {}
    finished: set[str] = set()
    intact = len(raw) <= MAX_NATIVE_EVENTS
    for item in raw[:MAX_NATIVE_EVENTS]:
        if (
            not isinstance(item, dict)
            or item.get("type") not in ("commandExecution", "fileChange")
            or item.get("phase") not in ("started", "completed")
            or not _evidence_id(item.get("item_id"))
        ):
            intact = False
            continue
        event = {field: item[field] for field in COMMAND_FIELDS if field in item}
        if (
            event.get("type") == "fileChange"
            and event.get("phase") == "completed"
            and (status := item.get("status")) in ("completed", "failed")
        ):
            event["status"] = status
        if evidence_kind is not None and "command_kind" in item:
            if not _command_claim(item, snapshot, evidence_kind):
                intact = False
            else:
                item_id, source, phase = (
                    item["item_id"],
                    item["source"],
                    item.get("phase"),
                )
                if phase == "started" and item_id not in started:
                    started[item_id] = source
                    event.update(command_kind=evidence_kind, source=source)
                elif (
                    phase == "completed"
                    and started.get(item_id) == source
                    and item_id not in finished
                    and type(exit_code := item.get("exit_code")) is int
                    and -(2**31) <= exit_code < 2**31
                ):
                    finished.add(item_id)
                    event.update(command_kind=evidence_kind, source=source)
                else:
                    intact = False
        events.append(event)
    return events, intact and len(started) == len(finished)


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
        self.events.append({"version": VERSION, "seq": self.seq, "type": kind, **data})

    def update(self, snapshot: dict, evidence_kind: str | None) -> None:
        for item in snapshot.get("messages", [])[:64]:
            text = item.get("text")
            key = ("message", item.get("item_id"))
            if key not in self.seen and isinstance(text, str):
                self.seen.add(key)
                self.publish("message", text=text[:4096])
        new_tools = []
        tools, _ = command_events(snapshot, evidence_kind)
        for event in tools:
            key = ("tool", event.get("item_id"), event.get("type"), event.get("phase"))
            if key not in self.seen:
                self.seen.add(key)
                self.publish("tool", tool=event)
                new_tools.append(event)
        reads = snapshot.get("file_reads")
        if isinstance(reads, list):
            for entry in reads[:MAX_NATIVE_EVENTS]:
                if not isinstance(entry, dict) or not _evidence_id(
                    entry.get("item_id")
                ):
                    continue
                key = ("file_read", entry["item_id"])
                if key not in self.seen:
                    self.seen.add(key)
                    new_tools.append({**entry, "type": "fileRead"})
        if new_tools and self.trace_tools is not None:
            self.trace_tools(new_tools)


class MountedRuns:
    def __init__(
        self,
        runtime: Runtime,
        sessions: MountedSessions,
        *,
        command_evidence_rules: Mapping[str, CommandEvidenceRule] | None = None,
    ) -> None:
        self.runtime = runtime
        self.sessions = sessions
        self.command_evidence_rules = MappingProxyType(
            dict(command_evidence_rules or {})
        )
        self.root = runtime.store.path / ".mounted-runs"
        self.root.mkdir(exist_ok=True, mode=0o700)
        if self.root.is_symlink():
            raise OSError("Каталог запусков должен находиться в томе Gateway")
        sync_directory(self.root.parent)
        self.logs: OrderedDict[tuple[str, str], EventLog] = OrderedDict()
        self.active: dict[str, tuple[str, asyncio.Task[None]]] = {}
        self.cancelled: set[tuple[str, str]] = set()
        self.executor_losses: set[tuple[str, str]] = set()
        # Значение показывает, инициировала ли потеря монтирования отмену.
        self.mount_losses: dict[tuple[str, str], bool] = {}
        self.unsafe_sessions: dict[str, str | None] = {}

    def workspace_lost(self, session_id: str) -> None:
        if active := self.active.get(session_id):
            key = (session_id, active[0])
            self.mount_losses.setdefault(key, key not in self.cancelled)
            self.cancelled.add(key)

    def executor_lost(self, session_id: str, run_id: object) -> None:
        active = self.active.get(session_id)
        if active is not None and run_id == active[0]:
            key = (session_id, active[0])
            if key not in self.cancelled:
                self.executor_losses.add(key)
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
            raise SessionError(409, "run_active")

    def _session_runs(self, session_id: str) -> Iterator[dict]:
        for path in self.root.glob("*/receipt.json"):
            record = self._receipt(session_id, path.parent.name)
            if record is not None:
                yield record

    def _require_prior_clearance(self, session_id: str) -> None:
        if any(
            previous["result"] is None or not previous["result"]["continuation_ready"]
            for previous in self._session_runs(session_id)
        ):
            raise SessionError(409, "previous_run_unconfirmed")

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
        if (
            not closed
            or reply.get("version") != VERSION
            or reply.get("cleanup_status") != "success"
        ):
            return False
        for key in tuple(self.logs):
            if key[0] == session_id:
                del self.logs[key]
        return True

    @staticmethod
    def _read_receipt(path: Path) -> dict:
        record = json.loads(path.read_text())
        if (
            not isinstance(record, dict)
            or record.get("version") != VERSION
            or not isinstance(record.get("started_at"), str)
            or not isinstance(profile := record.get("profile"), str)
            or (
                "command_evidence_kind" in record
                and not is_command_kind(record["command_evidence_kind"])
            )
        ):
            raise SessionError(503, "invalid_mounted_receipt")
        try:
            validate_provider_snapshot(record.get("profile_snapshot"), profile)
        except ContractError as error:
            raise SessionError(503, "invalid_mounted_receipt") from error
        return record

    @staticmethod
    def _read_result(path: Path) -> dict:
        result = json.loads(path.read_text())
        try:
            validate_mounted("run_result", result)
        except ContractError as error:
            raise SessionError(503, "invalid_mounted_result") from error
        return result

    def _receipt(self, session_id: str, run_id: str) -> dict | None:
        directory = self.root / run_id
        path = directory / "receipt.json"
        if not path.exists():
            return None
        record = self._read_receipt(path)
        if record["session_id"] != session_id:
            return None
        terminal = directory / "result.json"
        record["result"] = self._read_result(terminal) if terminal.exists() else None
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
        reads = []
        observed_at = time.monotonic()
        for event in events:
            if event["type"] == "fileRead":
                reads.append(event)
                continue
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
                outcome = event.get("status", "completed")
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
        if reads:
            self.runtime.trace.record_file_reads(
                record["session_id"],
                run_id=record["run_id"],
                task_id=record["task_id"],
                reads=reads,
            )

    def _open(self, session: MountedSession, body: dict, fingerprint: str) -> dict:
        session_id, run_id = session.session_id, body["run_id"]
        disk = self.runtime.store.disk
        directory = self.root / run_id
        if directory.exists():
            raise SessionError(409, "run_conflict")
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
                "version": VERSION,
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
            rule = self.command_evidence_rules.get(receipt["task_id"])
            if rule is not None:
                receipt["command_evidence_kind"] = rule.command_kind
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
        self.sessions.owned(request)
        body = await read_json(request)
        validate_mounted("run_start", body)
        if not body["prompt"].strip():
            raise SessionError(400, "empty_prompt")
        # Сохраняем идентичность квитанций, принятых до явной версии конверта.
        fingerprint = hashlib.sha256(
            encode({key: value for key, value in body.items() if key != "version"})
        ).hexdigest()
        async with self.sessions.locked(request) as session:
            run_id = body["run_id"]
            record = self._receipt(session.session_id, run_id)
            if record is not None:
                if record["fingerprint"] != fingerprint:
                    raise SessionError(409, "run_conflict")
                return web.json_response(self._public(record))
            if session.state != "ready" or not session.manager_handle:
                raise SessionError(409, "workspace_not_ready")
            self.ensure_no_active_run(session.session_id)
            self._require_prior_clearance(session.session_id)
            try:
                validate_provider_snapshot(session.profile_snapshot, session.profile)
            except ContractError as error:
                raise SessionError(409, "profile_incompatible") from error
            record = self._open(session, body, fingerprint)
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
            raise SessionError(404, "not_found")
        return (session.session_id, run_id), record

    async def status(self, request: web.Request) -> web.Response:
        _, record = self._known(request)
        return web.json_response(self._public(record))

    async def cancel(self, request: web.Request) -> web.Response:
        started = time.monotonic()
        self.sessions.owned(request)
        validate_mounted("control_request", await read_json(request))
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
            items = [
                {
                    "version": VERSION,
                    "seq": result["last_seq"],
                    "type": "result",
                    "result": result,
                }
            ]
        else:
            items = []
        return [item for item in items if item["seq"] > after]

    async def events(self, request: web.Request) -> web.StreamResponse:
        key, record = self._known(request)
        try:
            after = int(request.query.get("after", "0"))
            validate_mounted("event_cursor", after)
        except ValueError:
            raise SessionError(400, "invalid_cursor") from None
        entries = self._events_after(key, record, after)
        if entries and entries[0]["seq"] != after + 1:
            return web.json_response(
                {
                    "version": VERSION,
                    "error": "history_unavailable",
                    "earliest_seq": entries[0]["seq"],
                    "run_status": self._public(record),
                },
                status=409,
            )
        if record["result"] is not None and after >= record["result"]["last_seq"]:
            raise SessionError(400, "invalid_cursor")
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
        evidence_kind = record.get("command_evidence_kind")
        evidence_rule = (
            self.command_evidence_rules.get(record["task_id"])
            if evidence_kind is not None
            else None
        )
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
            if evidence_kind is not None and (
                evidence_rule is None or evidence_rule.command_kind != evidence_kind
            ):
                result.update(
                    execution_status="transport_error", **no_harness, **no_writers
                )
                runtime.error(result, "execution", "command_evidence_rule_unavailable")
                return
            manager_requested = True
            with self._trace_start(record, "sandbox_reserve"):
                reserved = await runtime.manager.request(
                    "POST",
                    manager_path + "/runs",
                    {**control, "timeout_s": request["timeout_s"]},
                )
                if any(
                    reserved.get(field) != value for field, value in control.items()
                ):
                    raise ValueError("manager_run_identity_mismatch")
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
                accepted = await runtime.harness.request(
                    "POST",
                    "/v1/runs",
                    {
                        "version": VERSION,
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
                        "command_evidence_rule": (
                            asdict(evidence_rule) if evidence_rule is not None else None
                        ),
                    },
                )
                if (
                    accepted.get("version") != VERSION
                    or accepted.get("run_id") != key[1]
                    or accepted.get("accepted") is not True
                ):
                    raise ValueError("harness_start_unconfirmed")
            snapshot = await self._wait(
                harness_path,
                key,
                request["timeout_s"] + 90,
                queue,
                evidence_kind=evidence_kind,
            )
            if "harness_provenance" in snapshot:
                validate_harness_provenance(snapshot["harness_provenance"])
                result["harness_provenance"] = snapshot["harness_provenance"]
            native = snapshot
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
                    await self._cancel_harness(harness_path, key, timeout=5)
                except IO_ERRORS:
                    runtime.error(result, "execution", "cancel_unconfirmed")
        finally:
            if manager_requested:
                await self._collect(record, result)
            if proxy_requested:
                await self._close_proxy(record, result)
            else:
                result["proxy_closed"] = True
            if key in self.executor_losses:
                result["execution_status"] = "transport_error"
                if not any(
                    error["code"] == "transport_error" for error in result["errors"]
                ):
                    runtime.error(result, "execution", "transport_error")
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
                thread_id, turn_id = native.get("thread_id"), native.get("turn_id")
                events, evidence_intact = command_events(native, evidence_kind)
                result["evidence"] = {
                    **identity,
                    "thread_id": thread_id,
                    "turn_id": turn_id,
                    "events": events,
                }
                if (
                    evidence_kind is not None
                    and native.get("evidence_complete") is True
                    and evidence_intact
                    and "harness_provenance" in result
                    and _evidence_id(thread_id)
                    and _evidence_id(turn_id)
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
            self.executor_losses.discard(key)
            self.mount_losses.pop(key, None)

    def _track_unsafe_result(self, result: dict) -> None:
        if not result["continuation_ready"]:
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
        snapshot = record["profile_snapshot"]
        return {
            **self._identity(record),
            "trace_id": record["run_id"],
            "task_id": record["task_id"],
            "provider_profile": record["profile"],
            "model": snapshot["model"],
            "provider_snapshot": snapshot,
            "execution_status": "interrupted",
            "collection_status": "not_started",
            "writers_stopped": False,
            "harness_released": False,
            "native_continuation_safe": False,
            "proxy_closed": False,
            "continuation_ready": False,
            "evidence_status": "incomplete"
            if "command_evidence_kind" in record
            else "not_required",
            "evidence": None,
            "errors": [],
            "tokens": self.runtime.unknown_tokens(snapshot, "not_started"),
            "provenance": self.runtime.provenance,
            "started_at": record["started_at"],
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
            if any(
                collection.get(field) != value for field, value in identity.items()
            ) or (collection.get("project_id") != self.runtime.project_id):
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
            if tokens.get("provider_snapshot") != record["profile_snapshot"]:
                raise ValueError("proxy_profile_mismatch")
            result["tokens"] = tokens["tokens"]
            self.runtime.trace.record_model_requests(
                record["session_id"],
                run_id=record["run_id"],
                task_id=record["task_id"],
                requests=tokens.get("request_trace"),
            )
            observed_model = tokens.get("observed_model")
            if observed_model is not None:
                result["observed_model"] = observed_model
            code = tokens.get("error")
            outcome = (
                PROXY_FAILURE_OUTCOMES.get(code) if isinstance(code, str) else None
            )
            if outcome is not None:
                self.runtime.error(result, "provider", code)
                if result["execution_status"] in {"success", "provider_error"}:
                    result["execution_status"] = outcome
        except IO_ERRORS as error:
            if isinstance(error, RemoteError) and error.code == "proxy_ref_fenced":
                result["proxy_closed"] = True
            else:
                result["tokens"] = self.runtime.unknown_tokens(
                    record["profile_snapshot"], "token_accounting_unavailable"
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
            record = self._read_receipt(path)
            terminal = path.parent / "result.json"
            result = self._read_result(terminal) if terminal.exists() else None
            self._release_status_reserve(path, record)
            if result is not None:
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
        key = (record["session_id"], record["run_id"])
        try:
            endpoint = f"/v1/sessions/{key[0]}/runs/{key[1]}"
            native = await self.runtime.harness.request("GET", endpoint, timeout=8)
            self._check_harness_run(native, key)
            if not native["done"]:
                await self._cancel_harness(endpoint, key, timeout=10)
            else:
                result["harness_released"] = native.get("released") is True
        except IO_ERRORS:
            self.runtime.error(result, "execution", "previous_turn_unconfirmed")
        await self._close_proxy(record, result)
        await self._collect(record, result)
        queue = self.logs.get(key)
        if queue is None:
            cursor = self.root / record["run_id"] / "cursor.json"
            seq = json.loads(cursor.read_text())["last_seq"] if cursor.exists() else 0
            queue = EventLog(seq=seq)
        self._finish(record, result, time.monotonic() - started, queue)
        return result

    @staticmethod
    def _check_harness_run(snapshot: dict, key: tuple[str, str]) -> None:
        if (
            snapshot.get("version") != VERSION
            or (snapshot.get("session_id"), snapshot.get("run_id")) != key
            or type(snapshot.get("done")) is not bool
        ):
            raise ValueError("harness_run_identity_mismatch")

    async def _cancel_harness(
        self, path: str, key: tuple[str, str], *, timeout: float
    ) -> None:
        snapshot = await self.runtime.harness.request(
            "POST", path + "/cancel", {"version": VERSION}, timeout=timeout
        )
        self._check_harness_run(snapshot, key)

    async def _wait(
        self,
        path: str,
        key: tuple[str, str],
        timeout: int,
        queue: EventLog,
        *,
        evidence_kind: str | None = None,
    ) -> dict:
        cancel_sent = False
        async with asyncio.timeout(timeout):
            while True:
                if key in self.cancelled and not cancel_sent:
                    cancel_deadline = asyncio.get_running_loop().time() + CANCEL_GRACE
                    await self._cancel_harness(path, key, timeout=5)
                    cancel_sent = True
                if cancel_sent and asyncio.get_running_loop().time() >= cancel_deadline:
                    raise TimeoutError
                snapshot = await self.runtime.harness.request("GET", path, timeout=5)
                self._check_harness_run(snapshot, key)
                queue.update(snapshot, evidence_kind)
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

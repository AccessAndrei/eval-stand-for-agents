"""Локальный журнал операций в доверенном томе Gateway."""

import json
import logging
import os
import re
import time
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any, BinaryIO

from services.common.storage import Storage, encode, sync_directory

LOGGER = logging.getLogger(__name__)
IDENTIFIER = re.compile(r"[0-9a-f]{32}")
DIGEST = re.compile(r"[0-9a-f]{64}")
TASK_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
RESERVE_PREFIX = "gateway-trace-reservation-"
RESERVED_NAME = re.compile(
    rf"{RESERVE_PREFIX}([0-9a-f]{{32}})(?:-([0-9a-f]{{32}}))?\.reserve"
)
SESSION_RESERVE_BYTES = 16 * 1024
RUN_RESERVE_BYTES = 160 * 1024
MAX_RECORD_BYTES = 4096
RECENT_SESSION_LIMIT = 16
MAX_TOOL_BATCH = 256
MAX_MODEL_REQUEST_BATCH = 128
TOOL_OPERATIONS = frozenset({"tool_command", "tool_file_change", "tool_file_read"})
OPERATIONS = (
    frozenset(
        {
            "session_open",
            "session_tunnel",
            "session_mount",
            "session_close",
            "run_start",
            "run_cancel",
            "run_result",
            "sandbox_reserve",
            "harness_start",
            "sandbox_collect",
            "llm_request",
            "llm_usage",
        }
    )
    | TOOL_OPERATIONS
)
OUTCOMES = frozenset(
    {
        "started",
        "completed",
        "success",
        "failed",
        "cancelled",
        "timeout",
        "interrupted",
        "command_error",
        "sandbox_error",
        "transport_error",
        "provider_error",
        "budget_exceeded",
        "storage_budget_exceeded",
        "auth_error",
        "complete",
        "incomplete",
        "not_started",
        "unknown",
    }
)
TOKEN_REASONS = frozenset(
    {"not_started", "token_accounting_unavailable", "upstream_usage_unconfirmed"}
)


def _duration(value: object) -> float | None:
    if type(value) not in (int, float) or not 0 <= value <= 1_000_000_000:
        return None
    return round(float(value), 6)


def _timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or len(value) > 40:
        return None
    try:
        moment = datetime.fromisoformat(value)
        return moment.astimezone(UTC) if moment.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def _tokens(value: object) -> dict[str, int | str | None]:
    raw = value if isinstance(value, Mapping) else {}
    counts: dict[str, int | str | None] = {}
    for field in ("actual", "input", "output", "cached"):
        count = raw.get(field)
        counts[field] = count if type(count) is int and 0 <= count < 2**63 else None
    reason = raw.get("unknown_reason")
    counts["unknown_reason"] = (
        None
        if counts["actual"] is not None
        else reason
        if isinstance(reason, str) and reason in TOKEN_REASONS
        else "unconfirmed"
    )
    return counts


class SessionTrace:
    def __init__(self, disk: Storage) -> None:
        self.disk = disk
        self.root = disk.root / ".session-traces"
        self._warned: set[str] = set()
        self._unsynced: set[str] = set()
        self._results: OrderedDict[str, tuple[int, set[str]]] = OrderedDict()

    @staticmethod
    def _reserve_name(session_id: str, run_id: str | None) -> str:
        if not IDENTIFIER.fullmatch(session_id) or (
            run_id is not None and not IDENTIFIER.fullmatch(run_id)
        ):
            raise ValueError("Некорректный идентификатор резерва JSONL-трейса")
        suffix = session_id if run_id is None else f"{session_id}-{run_id}"
        return RESERVE_PREFIX + suffix

    def reserve(self, session_id: str, run_id: str | None = None) -> None:
        size = SESSION_RESERVE_BYTES if run_id is None else RUN_RESERVE_BYTES
        self.disk.reserve(self._reserve_name(session_id, run_id), size)

    def release(self, session_id: str, run_id: str | None = None) -> None:
        reserve = self.disk.root / (self._reserve_name(session_id, run_id) + ".reserve")
        try:
            with self.disk.locked():
                reserve.unlink(missing_ok=True)
        except OSError:
            self._warn("release", "Не освобождён резерв JSONL-трейса")

    def prune_orphans(self, session_root: Path, run_root: Path) -> None:
        """Освобождает резервы, для которых запрос не успел получить квитанцию."""
        try:
            with self.disk.locked():
                for reserve in self.disk.root.glob(f"{RESERVE_PREFIX}*.reserve"):
                    match = RESERVED_NAME.fullmatch(reserve.name)
                    if match is None:
                        continue
                    session_id, run_id = match.groups()
                    receipt = (
                        run_root / run_id / "receipt.json"
                        if run_id is not None
                        else session_root / f"{session_id}.json"
                    )
                    if not receipt.exists():
                        reserve.unlink(missing_ok=True)
        except OSError:
            self._warn("prune", "Не очищены резервы JSONL-трейса без квитанций")

    def recover_closed(self, session_id: str, *, closed_at: float) -> None:
        """Дозаписать успех после сохранённого закрытия, если резерв остался."""
        reserve = self.disk.root / (self._reserve_name(session_id, None) + ".reserve")
        if not reserve.exists():
            return
        entry = self._entry(
            session_id,
            "session_close",
            run_id=None,
            task_id=None,
            outcome="success",
            started_at=None,
            finished_at=datetime.fromtimestamp(closed_at, UTC),
            duration=None,
            tokens=None,
        )
        if entry is not None and self._record([entry]):
            self.release(session_id)

    def record(
        self,
        session_id: str,
        operation: str,
        *,
        outcome: str,
        run_id: str | None = None,
        task_id: str | None = None,
        started: float | None = None,
        tokens: Mapping[str, object] | None = None,
    ) -> bool:
        finished_at = datetime.now(UTC)
        duration = (
            _duration(time.monotonic() - started) if started is not None else None
        )
        started_at = (
            finished_at - timedelta(seconds=duration) if duration is not None else None
        )
        if outcome == "started":
            finished_at = started_at or finished_at
            duration = None
        entry = self._entry(
            session_id,
            operation,
            run_id=run_id,
            task_id=task_id,
            outcome=outcome,
            started_at=started_at,
            finished_at=finished_at,
            duration=duration,
            tokens=tokens,
        )
        return entry is not None and self._record([entry])

    def record_tools(
        self,
        session_id: str,
        *,
        run_id: str,
        task_id: str | None = None,
        outcomes: Sequence[tuple[str, str, str | None, float | None]],
    ) -> bool:
        observed_at = datetime.now(UTC)
        entries = []
        observed_at_monotonic = time.monotonic()
        for operation, outcome, tool_id, started in outcomes[:MAX_TOOL_BATCH]:
            if operation not in TOOL_OPERATIONS:
                continue
            duration = (
                _duration(observed_at_monotonic - started)
                if started is not None
                else None
            )
            entry = self._entry(
                session_id,
                operation,
                run_id=run_id,
                task_id=task_id,
                outcome=outcome,
                started_at=observed_at - timedelta(seconds=duration)
                if duration is not None
                else None,
                finished_at=observed_at,
                duration=duration,
                tokens=None,
            )
            if entry is not None:
                entry["tool_id"] = self._tool_digest(tool_id)
                entry["duration_source"] = (
                    "gateway_observed" if duration is not None else None
                )
                entries.append(entry)
        return bool(entries) and self._record(entries)

    def record_model_requests(
        self,
        session_id: str,
        *,
        run_id: str,
        task_id: str | None = None,
        requests: object,
    ) -> bool:
        if not isinstance(requests, list):
            return False
        entries = []
        for request in requests[:MAX_MODEL_REQUEST_BATCH]:
            if not isinstance(request, dict):
                continue
            number = request.get("request_number")
            started_at = _timestamp(request.get("started_at"))
            finished_at = _timestamp(request.get("finished_at"))
            duration = _duration(request.get("duration_s"))
            if (
                type(number) is not int
                or not 1 <= number <= MAX_MODEL_REQUEST_BATCH
                or started_at is None
                or finished_at is None
                or duration is None
            ):
                continue
            entry = self._entry(
                session_id,
                "llm_request",
                run_id=run_id,
                task_id=task_id,
                outcome=request.get("outcome"),
                started_at=started_at,
                finished_at=finished_at,
                duration=duration,
                tokens=request.get("tokens"),
            )
            if entry is not None:
                entry["request_number"] = number
                entry["duration_source"] = "proxy_observed"
                entries.append(entry)
        return bool(entries) and self._record(entries)

    def record_file_reads(
        self,
        session_id: str,
        *,
        run_id: str,
        task_id: str | None = None,
        reads: Sequence[Mapping[str, Any]],
    ) -> bool:
        entries = []
        for read in reads[:MAX_TOOL_BATCH]:
            finished_at = _timestamp(read.get("finished_at"))
            duration = _duration(read.get("duration_s"))
            if finished_at is None or duration is None:
                continue
            entry = self._entry(
                session_id,
                "tool_file_read",
                run_id=run_id,
                task_id=task_id,
                outcome=read.get("outcome"),
                started_at=finished_at - timedelta(seconds=duration),
                finished_at=finished_at,
                duration=duration,
                tokens=None,
            )
            if entry is not None:
                entry["tool_id"] = self._tool_digest(read.get("item_id"))
                entry["duration_source"] = "harness_observed"
                entries.append(entry)
        return bool(entries) and self._record(entries)

    @staticmethod
    def _tool_digest(tool_id: str | None) -> str | None:
        if not isinstance(tool_id, str) or not 1 <= len(tool_id) <= 128:
            return None
        if DIGEST.fullmatch(tool_id):
            return tool_id
        return sha256(tool_id.encode("utf-8", errors="replace")).hexdigest()

    def record_result(self, result: Mapping[str, Any]) -> bool:
        """Восстановление использует исходные времена из устойчивого итога запуска."""
        outcome = result.get("execution_status")
        entry = self._entry(
            result.get("session_id"),
            "run_result",
            run_id=result.get("run_id"),
            task_id=result.get("task_id"),
            outcome=outcome,
            started_at=_timestamp(result.get("started_at")),
            finished_at=_timestamp(result.get("finished_at")) or datetime.now(UTC),
            duration=None
            if outcome == "interrupted"
            else _duration(result.get("duration_s")),
            tokens=result.get("tokens"),
        )
        return entry is not None and self._record([entry])

    @staticmethod
    def _entry(
        session_id: object,
        operation: str,
        *,
        run_id: object,
        task_id: object,
        outcome: object,
        started_at: datetime | None,
        finished_at: datetime,
        duration: float | None,
        tokens: object,
    ) -> dict[str, Any] | None:
        if not isinstance(session_id, str) or not IDENTIFIER.fullmatch(session_id):
            return None
        if operation not in OPERATIONS:
            return None
        if run_id is not None and (
            not isinstance(run_id, str) or not IDENTIFIER.fullmatch(run_id)
        ):
            return None
        if operation == "run_result" and run_id is None:
            return None
        if not isinstance(task_id, str) or not TASK_ID.fullmatch(task_id):
            task_id = None
        outcome = (
            outcome if isinstance(outcome, str) and outcome in OUTCOMES else "unknown"
        )
        if outcome == "started" and started_at is None:
            started_at = finished_at
        return {
            "version": "v1",
            "timestamp": finished_at.isoformat(),
            "started_at": started_at.isoformat() if started_at else None,
            "session_id": session_id,
            "trace_id": run_id or session_id,
            "run_id": run_id,
            "task_id": task_id,
            "operation": operation,
            "phase": "start" if outcome == "started" else "finish",
            "outcome": outcome,
            "duration_s": duration,
            "tokens": _tokens(tokens)
            if operation in {"llm_request", "llm_usage", "run_result"}
            else None,
        }

    def _record(self, entries: list[dict[str, Any]]) -> bool:
        operation = entries[0]["operation"]
        try:
            written = self._append(entries)
        except (OSError, ValueError):
            self._warn(operation, "Запись JSONL-трейса сессии недоступна")
            return False
        if written:
            self._warned.discard(operation)
        return written

    def _append(self, entries: list[dict[str, Any]]) -> bool:
        first = entries[0]
        session_id = first["session_id"]
        path = self.root / f"{session_id}.jsonl"
        data = b"".join(encode(entry) + b"\n" for entry in entries)
        operation = first["operation"]
        dedupe_key = self._dedupe_key(first)
        reserve = self.disk.root / (
            self._reserve_name(session_id, first["run_id"]) + ".reserve"
        )
        terminal = dedupe_key is not None and operation != "llm_request"
        with self.disk.locked():
            created = not path.exists()
            if created and not self._charge(reserve, len(data), operation, terminal):
                return False
            self.root.mkdir(mode=0o700, exist_ok=True)
            descriptor = os.open(
                path, os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600
            )
            needs_directory_sync = created or session_id in self._unsynced
            with os.fdopen(descriptor, "r+b") as stream:
                offset = self._repair_tail(stream)
                already_indexed = session_id in self._results
                results = (
                    self._results_through(stream, session_id, offset)
                    if dedupe_key
                    else None
                )
                if results is not None and dedupe_key in results:
                    if not already_indexed or needs_directory_sync:
                        self._unsynced.add(session_id)
                        os.fsync(stream.fileno())
                        needs_directory_sync = True
                else:
                    if not created and not self._charge(
                        reserve, len(data), operation, terminal
                    ):
                        return False
                    self._unsynced.add(session_id)
                    if os.write(stream.fileno(), data) != len(data):
                        stream.truncate(offset)
                        raise OSError("Не записана полная строка JSONL")
                    os.fsync(stream.fileno())
                    if results is not None and dedupe_key is not None:
                        results.add(dedupe_key)
                        self._results[session_id] = (offset + len(data), results)
            if needs_directory_sync:
                sync_directory(self.root)
                sync_directory(self.disk.root)
            self._unsynced.discard(session_id)
        return True

    def _charge(self, reserve: Path, size: int, operation: str, terminal: bool) -> bool:
        try:
            credit = reserve.open("r+b", buffering=0)
        except FileNotFoundError:
            self._warn(operation, "Резерв JSONL-трейса недоступен")
            return False
        with credit:
            remaining = os.fstat(credit.fileno()).st_size
            # Повторы операций не расходуют место для устойчивого финала.
            protected = 0 if terminal else MAX_RECORD_BYTES
            if remaining - protected >= size:
                credit.truncate(remaining - size)
                os.fsync(credit.fileno())
                return True
        self._warn(operation, "Достигнута квота тома Gateway для JSONL-трейса")
        return False

    def _warn(self, operation: str, message: str) -> None:
        if operation not in self._warned:
            LOGGER.warning("%s operation=%s", message, operation)
            self._warned.add(operation)

    @staticmethod
    def _repair_tail(stream: BinaryIO) -> int:
        """После прерванной записи удалить только незавершённую строку."""
        end = stream.seek(0, os.SEEK_END)
        start = max(0, end - MAX_RECORD_BYTES)
        stream.seek(start)
        tail = stream.read()
        if not tail or tail.endswith(b"\n"):
            return end
        last_newline = tail.rfind(b"\n")
        if last_newline < 0 and start:
            raise OSError("Повреждён хвост JSONL-трейса")
        end = start + last_newline + 1
        stream.truncate(end)
        os.fsync(stream.fileno())
        return end

    @staticmethod
    def _dedupe_key(entry: dict[str, Any]) -> str | None:
        if (
            entry.get("operation") == "session_close"
            and entry.get("outcome") == "success"
        ):
            return "session_close"
        run_id = entry.get("run_id")
        if isinstance(run_id, str) and IDENTIFIER.fullmatch(run_id):
            if entry.get("operation") == "run_result":
                return run_id
            if entry.get("operation") == "llm_request":
                return f"llm_requests:{run_id}"
        return None

    def _results_through(
        self, stream: BinaryIO, session_id: str, offset: int
    ) -> set[str]:
        previous, results = self._results.pop(session_id, (0, set()))
        if previous > offset:
            previous, results = 0, set()
        stream.seek(previous)
        for line in stream:
            entry = json.loads(line)
            if isinstance(entry, dict) and (key := self._dedupe_key(entry)) is not None:
                results.add(key)
        self._results[session_id] = (offset, results)
        if len(self._results) > RECENT_SESSION_LIMIT:
            self._results.popitem(last=False)
        return results

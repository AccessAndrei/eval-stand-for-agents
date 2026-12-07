"""Последовательная оценка локальных папок через рабочие сессии v1."""

from __future__ import annotations

import asyncio
import errno
import os
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

from client.session import ClientError, CloseReport, MountedClient, MountedSession
from contracts import ContractError
from contracts.mounted import validate_mounted
from contracts.mounted_report import (
    course_model_status,
    quality_totals,
    smoke_totals,
    validate_course_model_evidence,
    writes_finished,
)
from services.common.storage import Storage, StorageBudgetExceeded, encode

from .catalog import PROTECTED_PATH, CatalogError, Task, validate_mounted_task
from .checkers import run_checker
from .evidence import TOOL_FIELDS, mounted_command_evidence, mounted_evidence_metadata
from .mounted_files import (
    MAX_WORKTREE_BYTES,
    MAX_WORKTREE_FILES,
    WorkspaceTreeError,
    inspect_worktree,
    prepare_fixture,
    read_fixture_tree,
)

TRACE_RESERVE_BYTES = 131_072
MAX_TRACE_EVENTS = 256
RUN_RESERVE_BYTES = MAX_WORKTREE_BYTES + TRACE_RESERVE_BYTES
CONTINUE_ERRORS = {"command_error", "timeout", "budget_exceeded"}
CONTINUE_EXECUTION = {"success", *CONTINUE_ERRORS}
REPORT_HEADER_BYTES = 4_096
REPORT_ROW_BYTES = 4_000_000 + 16_384
MAX_JOBS = 4
INTERRUPTED = "operator_interrupted"
INTERRUPTION_REASON = "Прогон прерван оператором"
NOT_STARTED = "Набор ещё не дошёл до задачи"
COLLECTION_FAILURES = {
    "workspace_mount_lost",
    "writers_unconfirmed",
    "collection_unconfirmed",
}
TRANSIENT_FAILURES = {"transport_error", *COLLECTION_FAILURES}
UPSTREAM_GENERATION_TIMEOUT = "upstream_generation_timeout"
ProtectedTree = tuple[tuple[str, ...], dict[str, str]]


def now() -> str:
    return datetime.now(UTC).isoformat()


def report_reserve_bytes(task_count: int) -> int:
    return REPORT_HEADER_BYTES + REPORT_ROW_BYTES * task_count


def _row(task: Task, *, smoke: bool) -> dict[str, Any]:
    row = {
        "task_id": task.id,
        "session_id": None,
        "run_id": None,
        "result": None,
        "started_at": None,
        "finished_at": None,
        "duration_s": None,
        "files_status": "not_run",
        "cleanup_status": "not_run",
        "cleanup": None,
        "evidence_status": "not_run",
        "checker_status": "not_run",
        "checker_reason": None,
        "skip_reason": NOT_STARTED,
        "trace_path": None,
        "artifact_path": None,
        "errors": [],
    }
    if smoke:
        row["smoke_status"] = "not_run"
    return row


def _error(row: dict, stage: str, code: str, message: str) -> None:
    row["errors"].append({"stage": stage, "code": code, "message": message})


@contextmanager
def _spend_work_capacity(storage: Storage, reserve: Path, size: int) -> Iterator[None]:
    # Обход хранилища видит резерв до записи или увеличившийся файл после неё.
    with storage.locked():
        if size:
            with reserve.open("r+b") as stream:
                remaining = os.fstat(stream.fileno()).st_size - size
                if remaining < TRACE_RESERVE_BYTES:
                    raise OSError(errno.ENOSPC, "Исчерпан резерв записи экспорта")
                stream.truncate(remaining)
        yield


def _trace_event(event: dict) -> dict:
    record = {"seq": event["seq"], "type": event["type"]}
    if event["type"] == "tool":
        tool = event["tool"]
        metadata = {
            field: value
            for field in TOOL_FIELDS
            if isinstance(value := tool.get(field), str)
            and len(value) <= 64
            and value.isascii()
            and value.replace("_", "").replace("-", "").isalnum()
        }
        exit_code = tool.get("exit_code")
        if type(exit_code) is int and -(2**31) <= exit_code < 2**31:
            metadata["exit_code"] = exit_code
        record["tool"] = metadata
    return record


def _protected_tree(workdir: Path) -> ProtectedTree:
    tree, contents = read_fixture_tree(
        workdir, max_bytes=MAX_WORKTREE_BYTES, max_files=MAX_WORKTREE_FILES
    )
    prefix = PROTECTED_PATH + "/"
    return (
        tuple(
            path
            for path in tree.directories
            if path == PROTECTED_PATH or path.startswith(prefix)
        ),
        {
            path: sha256(data).hexdigest()
            for path, data in contents.items()
            if path.startswith(prefix)
        },
    )


async def _receive(
    session: MountedSession, task: Task, run_id: str, profile: str, trace: dict
) -> dict:
    result = None
    async for event in session.events(run_id, timeout=task.timeout_s + 160):
        _record_event(trace, event)
        if event["type"] == "result":
            # MountedSession.events проверяет схему вложенного run_result.
            result = _result_for_report(event["result"], session, task, run_id, profile)
    # MountedSession.events завершается без ошибки только после result.
    assert result is not None
    return result


def _record_event(trace: dict, event: dict) -> None:
    if len(trace["events"]) < MAX_TRACE_EVENTS:
        trace["events"].append(_trace_event(event))
    else:
        trace["truncated"] = True


def _result_for_report(
    result: dict, session: MountedSession, task: Task, run_id: str, profile: str
) -> dict:
    if (
        result["session_id"] != session.session_id
        or result["run_id"] != run_id
        or result.get("task_id") != task.id
        or result.get("provider_profile") != profile
    ):
        raise ContractError("Итог относится к другой попытке или профилю")
    if "evidence" in result:
        result = {**result, "evidence": mounted_evidence_metadata(result["evidence"])}
    try:
        encode(result)
    except (ValueError, RecursionError) as error:
        raise ContractError("Итог невозможно сохранить в отчёте") from error
    return result


async def _record_terminal_status(
    session: MountedSession,
    task: Task,
    run_id: str,
    profile: str,
    row: dict,
    trace: dict,
) -> None:
    try:
        persisted = (await session.run_status(run_id)).get("result")
        if persisted is None:
            return
        validate_mounted("run_result", persisted)
        result = _result_for_report(persisted, session, task, run_id, profile)
        row.update(result=result, evidence_status=result["evidence_status"])
        last = trace["events"][-1]["seq"] if trace["events"] else 0
        seq = result.get("last_seq")
        if type(seq) is int and seq > last:
            if seq > last + 1:
                trace["truncated"] = True
            _record_event(trace, {"seq": seq, "type": "result"})
    except (ClientError, ContractError) as error:
        code = error.code if isinstance(error, ClientError) else "invalid_result"
        _error(row, "execution", code, "Не удалось прочитать итог прерванной попытки")


def _record_close(row: dict, report: CloseReport) -> None:
    server = report.server or {}
    server_status = server.get("cleanup_status")
    row["cleanup_status"] = "success" if report.ok else "failed"
    row["cleanup"] = {
        "server_status": server_status,
        "export_drained": report.export_drained,
        "tunnel_closed": report.tunnel_closed,
        "error": report.server_error.code if report.server_error else None,
    }
    if not report.ok:
        _error(row, "cleanup", "cleanup_failed", "Очистка сессии не подтверждена")


def _skip_check(row: dict, status: str, reason: str, *, smoke: bool = False) -> str:
    row["skip_reason"] = reason
    if smoke:
        row["smoke_status"] = "technical_skip"
    else:
        row.update(checker_status=status, checker_reason=reason)
    return status


def _evidence_skip(row: dict, reason: str) -> str:
    row["evidence_status"] = "incomplete"
    _error(row, "evidence", "evidence_unconfirmed", reason)
    return _skip_check(row, "not_run_evidence_incomplete", reason)


def _run_error(result: dict) -> str | None:
    for error in result["errors"]:
        code = error.get("code") if isinstance(error, dict) else None
        if not isinstance(code, str):
            return "invalid_result"
        if code == "timeout" and error.get("stage") in {
            "provider",
            "sandbox",
            "mount",
            "collection",
        }:
            return code
        if code not in CONTINUE_ERRORS:
            return code
    status = result["execution_status"]
    return None if status in CONTINUE_EXECUTION else status


def _confirmed_teardown(row: dict) -> bool:
    result, cleanup = row["result"], row["cleanup"]
    return (
        result is not None
        and cleanup is not None
        and row["cleanup_status"] == "success"
        and cleanup["server_status"] == "success"
        and cleanup["export_drained"]
        and cleanup["tunnel_closed"]
        and cleanup["error"] is None
        and result.get("proxy_closed") is True
        and result.get("harness_released") is True
    )


def measured_timeout(row: dict) -> str | None:
    result = row["result"]
    if (
        result is None
        or result["execution_status"] != "timeout"
        or row["errors"]
        or row["files_status"] != "confirmed"
        or not _confirmed_teardown(row)
        or not writes_finished(row)
    ):
        return None
    execution_timeout = ("execution", "timeout")
    upstream_timeout = ("provider", UPSTREAM_GENERATION_TIMEOUT)
    errors = {(error["stage"], error["code"]) for error in result["errors"]}
    if not errors or errors == {execution_timeout}:
        return "timeout"
    if upstream_timeout in errors and errors <= {upstream_timeout, execution_timeout}:
        return UPSTREAM_GENERATION_TIMEOUT
    return None


def recoverable_failure(row: dict) -> bool:
    if not _confirmed_teardown(row):
        return False
    result = row["result"]
    errors = {error["code"] for error in result["errors"]} - CONTINUE_ERRORS
    failure = _run_error(result)
    if failure not in TRANSIENT_FAILURES or errors - TRANSIENT_FAILURES:
        return False
    if errors & COLLECTION_FAILURES:
        return {error["code"] for error in row["errors"]} == {"worktree_unconfirmed"}
    return writes_finished(row) and not row["errors"]


def _evaluate(
    task: Task,
    workdir: Path,
    row: dict,
    protected_before: ProtectedTree | None,
    *,
    smoke: bool,
    run_error: str | None,
    measure_timeouts: bool,
) -> str | None:
    result = row["result"]
    if not writes_finished(row):
        row["files_status"] = "unconfirmed"
        if task.evidence_required:
            row["evidence_status"] = "incomplete"
        _error(row, "collection", "worktree_unconfirmed", "Рабочая папка не сверена")
        return _skip_check(
            row,
            "not_run_collection_failed",
            "Состояние рабочей папки не подтверждено",
            smoke=smoke,
        )
    protected_after = None
    tree = None
    try:
        if task.evidence_required and not smoke:
            protected_after = _protected_tree(workdir)
        else:
            tree = inspect_worktree(workdir)
    except WorkspaceTreeError:
        row["files_status"] = "unsafe"
        if task.evidence_required:
            row["evidence_status"] = "incomplete"
        _error(row, "collection", "unsafe_worktree", "Рабочая папка нарушает границы")
        return _skip_check(
            row, "not_run_collection_failed", "Рабочая папка небезопасна", smoke=smoke
        )
    row["files_status"] = "confirmed"
    if smoke:
        if row["cleanup_status"] != "success" or run_error is not None:
            return _skip_check(
                row,
                "not_run_execution_failed",
                "Инфраструктурный исход попытки",
                smoke=True,
            )
        if result["execution_status"] != "success" or result["errors"]:
            row.update(
                smoke_status="failed", skip_reason="Запуск не завершился успешно"
            )
            return None
        assert tree is not None
        if any(name == task.answer_file for name, _ in tree.files):
            row["smoke_status"] = "passed"
        else:
            row.update(smoke_status="failed", skip_reason="Ожидаемый файл отсутствует")
        return None
    timed_out = measure_timeouts and result["execution_status"] == "timeout"
    if not timed_out and (
        run_error is not None or result["execution_status"] not in CONTINUE_EXECUTION
    ):
        return _skip_check(
            row,
            "not_run_execution_failed",
            "Инфраструктурный исход попытки",
        )

    if (rule := task.command_evidence_rule) is not None:
        if protected_before is None or protected_before != protected_after:
            return _evidence_skip(row, "Не подтверждена неизменность защищённых входов")
    if timed_out:
        return _skip_check(row, "not_run_execution_failed", "Истёк таймаут попытки")
    evidence = (
        mounted_command_evidence(result, protected_before[1], rule)
        if rule is not None
        else None
    )
    check = run_checker(
        task,
        workdir,
        run_id=row["run_id"],
        evidence=evidence,
    )
    row["checker_status"] = check["checker_status"]
    row["checker_reason"] = check["reason"][:2048]
    if row["checker_status"] == "checker_error":
        _error(row, "checker", "checker_error", "Доверенный чекер завершился ошибкой")
        return "checker_error"
    if row["checker_status"] == "not_run_evidence_incomplete":
        return _evidence_skip(row, row["checker_reason"])
    return None


async def _attempt(
    client: MountedClient,
    storage: Storage,
    directory: Path,
    task: Task,
    profile: str,
    row: dict,
    *,
    smoke: bool,
    checker_lock: asyncio.Lock,
    measure_timeouts: bool,
    on_stop: Callable[[str], None] | None = None,
    on_result: Callable[[dict], None] | None = None,
) -> str | None:
    run_id = uuid4().hex
    reserve = storage.reserve(f"mounted-run-{run_id}", RUN_RESERVE_BYTES)
    started = time.monotonic()
    row.update(run_id=run_id, started_at=now(), skip_reason=None)
    attempt = directory / run_id
    workdir = attempt / "work"
    trace = {
        "version": "v1",
        "session_id": None,
        "run_id": run_id,
        "task_id": task.id,
        "events": [],
        "truncated": False,
    }
    stop_reason = None
    try:
        attempt.mkdir(mode=0o700)
        prepare_fixture(task, workdir, storage=storage, reserve=reserve)
        row["artifact_path"] = f"{run_id}/work"
        protected_before = None
        if task.evidence_required and not smoke:
            try:
                protected_before = _protected_tree(workdir)
            except WorkspaceTreeError:
                return _evidence_skip(row, "Не удалось сверить защищённые входы")
            directories, manifest = protected_before
            if (
                PROTECTED_PATH not in directories
                or not manifest
                or manifest != task.input_manifest
            ):
                return _evidence_skip(row, "Защищённые входы не совпадают с фикстурой")
        capacity = reserve.stat().st_size - TRACE_RESERVE_BYTES
        if capacity < 0:
            raise StorageBudgetExceeded("storage_budget_exceeded")
        session = client.session(
            workdir,
            profile=profile,
            mode="rw",
            protected_paths=(PROTECTED_PATH,) if task.evidence_required else (),
            write_limit=capacity,
            spend_write=lambda size: _spend_work_capacity(storage, reserve, size),
            entry_limit=MAX_WORKTREE_FILES,
        )
        row["session_id"] = trace["session_id"] = session.session_id
        interrupted = False
        start_sent = False
        try:
            await session.mount()
            start_sent = True
            await session.start_run(**task.mounted_request(run_id))
            row["result"] = await _receive(session, task, run_id, profile, trace)
            row["evidence_status"] = row["result"]["evidence_status"]
            if on_stop is not None:
                code = _run_error(row["result"])
                if (
                    measure_timeouts
                    and code is None
                    and row["result"]["execution_status"] == "timeout"
                ):
                    code = "timeout"
                if code is not None:
                    on_stop(code)
            if on_result is not None:
                on_result(row["result"])
        except (ClientError, ContractError) as error:
            code = error.code if isinstance(error, ClientError) else "invalid_result"
            stage = error.stage if isinstance(error, ClientError) else "execution"
            _error(row, stage, code, "Не удалось получить подтверждённый итог попытки")
            stop_reason = code
            if on_stop is not None:
                on_stop(code)
        except asyncio.CancelledError:
            interrupted = True
            if on_stop is not None:
                on_stop(INTERRUPTED)
        finally:
            close = asyncio.create_task(session.close())
            try:
                await asyncio.shield(close)
            except asyncio.CancelledError:
                interrupted = True
            _record_close(row, await close)
        run_error = None
        check_reason = None
        if not interrupted:
            result = row["result"]
            run_error = _run_error(result) if result is not None else None
            try:
                async with checker_lock:
                    checking = asyncio.create_task(
                        asyncio.to_thread(
                            _evaluate,
                            task,
                            workdir,
                            row,
                            protected_before,
                            smoke=smoke,
                            run_error=run_error,
                            measure_timeouts=measure_timeouts,
                        )
                    )
                    while True:
                        try:
                            check_reason = await asyncio.shield(checking)
                            break
                        except asyncio.CancelledError:
                            if checking.cancelled():
                                raise
                            interrupted = True
            except asyncio.CancelledError:
                interrupted = True
        if interrupted:
            _error(row, "execution", INTERRUPTED, INTERRUPTION_REASON)
            row["files_status"] = "unconfirmed"
            _skip_check(
                row, "not_run_execution_failed", INTERRUPTION_REASON, smoke=smoke
            )
            if start_sent and row["result"] is None:
                await _record_terminal_status(
                    session, task, run_id, profile, row, trace
                )
        storage.finalize(reserve, attempt / "trace.json", trace)
        row["trace_path"] = f"{run_id}/trace.json"
        if interrupted:
            return INTERRUPTED
        if row["cleanup_status"] != "success":
            return "cleanup_failed"
        if stop_reason is not None:
            return stop_reason
        return run_error if run_error is not None else check_reason
    finally:
        row.update(finished_at=now(), duration_s=time.monotonic() - started)
        # История остаётся на месте, освобождается только остаток резерва.
        with storage.locked():
            reserve.unlink(missing_ok=True)


def _report(
    batch_id: str,
    profile: str,
    started: str,
    rows: list[dict],
    *,
    smoke: bool,
    model_evidence: dict[str, Any] | None,
    interrupted: bool,
) -> dict:
    report = {
        "version": "v1",
        "batch_id": batch_id,
        "provider_profile": profile,
        "started_at": started,
        "finished_at": now(),
        "tasks": rows,
        **(smoke_totals(rows) if smoke else quality_totals(rows)),
        "course_model_status": course_model_status(rows, model_evidence),
    }
    if smoke:
        report["mode"] = "smoke"
    if interrupted:
        report.update(interrupted=True, success=False)
    return report


async def run_mounted_batch(
    client: MountedClient,
    *,
    profile: str,
    results: Path,
    tasks: tuple[Task, ...],
    storage_limit: int = 1_000_000_000,
    smoke: bool = False,
    model_evidence: dict[str, Any] | None = None,
    jobs: int = 1,
    allow_recovery: bool = False,
) -> tuple[Path, dict]:
    """Зарезервировать отчёт и выполнить датасет через один headless-клиент."""
    if type(jobs) is not int or not 1 <= jobs <= MAX_JOBS:
        raise CatalogError(f"Число параллельных задач должно быть от 1 до {MAX_JOBS}")
    if jobs > 1 and smoke:
        raise CatalogError("Параллельность доступна только для оценки качества")
    if allow_recovery and smoke:
        raise CatalogError(
            "Повтор технических попыток доступен только для оценки качества"
        )
    if not tasks or len({task.id for task in tasks}) != len(tasks):
        raise CatalogError("Нужен непустой набор задач с уникальными ID")
    if model_evidence is not None:
        if smoke:
            raise CatalogError("Данные о допуске модели применяются к оценке качества")
        validate_course_model_evidence(model_evidence)
    try:
        validate_mounted("profile", profile)
    except ContractError as error:
        raise CatalogError("Недопустимый профиль v1") from error
    for task in tasks:
        validate_mounted_task(task, check_answer_path=smoke)
    batch_id = uuid4().hex
    storage = Storage(results, storage_limit)
    reserve = storage.reserve(
        f"mounted-batch-{batch_id}", report_reserve_bytes(len(tasks))
    )
    directory = results / batch_id
    started = now()
    rows = [_row(task, smoke=smoke) for task in tasks]
    stop_reason: str | None = None
    stopped_after: int | None = None
    admitted = 0
    models: dict[str, str] = {}
    pending = iter(zip(tasks, rows, strict=True))
    checker_lock = asyncio.Lock()
    admission = asyncio.Event()
    admission.set()
    awaiting_cleanup: set[str] = set()

    def stop(reason: str) -> None:
        nonlocal stop_reason, stopped_after
        if stop_reason is None:
            stopped_after = admitted
            stop_reason = reason
        elif reason == INTERRUPTED:
            stop_reason = reason
        admission.set()

    def record_model(result: dict, row: dict) -> str | None:
        for field in ("model", "observed_model"):
            model = result.get(field)
            if model is not None and models.setdefault(field, model) != model:
                _error(
                    row,
                    "provider",
                    "model_version_changed",
                    "Версия модели изменилась внутри набора",
                )
                return "model_version_changed"
        return None

    async def work() -> None:
        nonlocal admitted
        while stop_reason is None:
            await asyncio.sleep(0)
            await admission.wait()
            if stop_reason is not None or (entry := next(pending, None)) is None:
                return
            task, row = entry
            admitted += 1
            row["skip_reason"] = None
            observed = False
            model_error = None

            def result_received(result: dict) -> None:
                nonlocal observed, model_error
                observed = True
                model_error = record_model(result, row)
                if model_error is not None:
                    stop(model_error)

            def report_failure(reason: str) -> None:
                if (
                    stop_reason is None
                    and allow_recovery
                    and reason
                    in {*TRANSIENT_FAILURES, "timeout", UPSTREAM_GENERATION_TIMEOUT}
                ):
                    awaiting_cleanup.add(task.id)
                    admission.clear()
                else:
                    stop(reason)

            try:
                failure = await _attempt(
                    client,
                    storage,
                    directory,
                    task,
                    profile,
                    row,
                    smoke=smoke,
                    checker_lock=checker_lock,
                    measure_timeouts=allow_recovery,
                    on_stop=report_failure if jobs > 1 else None,
                    on_result=result_received if jobs > 1 else None,
                )
            except StorageBudgetExceeded:
                failure = "storage_budget_exceeded"
                _error(row, "storage", failure, "Недостаточно места для попытки")
            except (OSError, WorkspaceTreeError):
                failure = "runner_io_error"
                _error(row, "runner", failure, "Ошибка локальной папки или отчёта")
            if any(error["code"] == INTERRUPTED for error in row["errors"]):
                failure = INTERRUPTED
            if not observed and row["result"]:
                model_error = record_model(row["result"], row)
            failure = failure or model_error
            if failure is not None and not (
                allow_recovery
                and model_error is None
                and (recoverable_failure(row) or measured_timeout(row) is not None)
            ):
                stop(failure)
            awaiting_cleanup.discard(task.id)
            if not awaiting_cleanup or stop_reason is not None:
                admission.set()
            if smoke and row["run_id"] is not None and row["errors"]:
                row["smoke_status"] = "technical_skip"
                if row["skip_reason"] is None:
                    row["skip_reason"] = "Попытка не подтверждена: " + str(failure)
            if row["result"] is None and not row["skip_reason"]:
                row["skip_reason"] = "Попытка не подтверждена: " + str(failure)

    try:
        directory.mkdir(mode=0o700)
        try:
            async with client:
                if jobs == 1:
                    await work()
                else:
                    async with asyncio.TaskGroup() as group:
                        for _ in range(jobs):
                            group.create_task(work())
        except asyncio.CancelledError:
            stop(INTERRUPTED)
        if stop_reason is not None:
            for row in rows:
                if row["skip_reason"] == NOT_STARTED:
                    row["skip_reason"] = (
                        INTERRUPTION_REASON
                        if stop_reason == INTERRUPTED
                        else "Запуск остановлен: " + stop_reason
                    )
        report = _report(
            batch_id,
            profile,
            started,
            rows,
            smoke=smoke,
            model_evidence=model_evidence,
            interrupted=stop_reason == INTERRUPTED,
        )
        if jobs > 1:
            report["jobs"] = jobs
            if allow_recovery and report["technical_skips"] and stopped_after is None:
                # v1 требует границу допущенных задач даже при обработке всего набора.
                stopped_after = admitted
            if stopped_after is not None:
                report["stopped_after"] = stopped_after
        path = directory / "report.json"
        storage.finalize(reserve, path, report)
        return path, report
    finally:
        with storage.locked():
            reserve.unlink(missing_ok=True)

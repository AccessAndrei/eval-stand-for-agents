"""Отдельные попытки БАФ и барьер перед доверенным локальным чеком."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from threading import Event
from typing import Any

import pytest

from baf.runner import mounted_batch
from baf.runner.catalog import (
    CatalogError,
    FixtureFile,
    Task,
    load_catalog_command_rules,
    load_dataset,
)
from baf.runner.mounted_batch import (
    RUN_RESERVE_BYTES,
    report_reserve_bytes,
    run_mounted_batch,
)
from client.session import ClientError, CloseReport
from contracts import ContractError
from contracts.mounted_report import validate_mounted_report
from services.common.storage import Storage

FIXTURE = b"\xff\x00"
CONTROL_DATASET = Path(__file__).resolve().parents[1] / "baf" / "control.yaml"
B5_RULE = load_catalog_command_rules(CONTROL_DATASET.parent)["B5.1"]
CHECKER = """
import json
import sys
from pathlib import Path

work = Path(sys.argv[1])
assert (work.parent / "closed").exists(), "запущен до закрытия"
Path("checker-ran").touch()
assert (work / "nested" / "bytes.bin").read_bytes() == b"\\xff\\x00"
answer = work / "answer.txt"
passed = answer.is_file() and answer.read_text() == "ok"
print(json.dumps({"pass": passed, "reason": "ok" if passed else "incorrect"}))
"""


def task(root: Path, task_id: str) -> Task:
    directory = root / task_id
    directory.mkdir(parents=True)
    (directory / "check.py").write_text(CHECKER, encoding="utf-8")
    return Task(
        id=task_id,
        baf=task_id.split(".")[0],
        directory=directory,
        messages=("создай answer.txt",),
        timeout_s=5,
        fixture_files=(
            FixtureFile("nested/bytes.bin", FIXTURE, sha256(FIXTURE).hexdigest()),
        ),
        fixture_directories=("nested", "empty"),
        answer_file="answer.txt",
    )


def b5_task() -> Task:
    return next(task for task in load_dataset(CONTROL_DATASET) if task.id == "B5.1")


def b5_evidence(
    session_id: str,
    run_id: str,
    *,
    completed: bool = True,
    exit_code: int = 0,
    marked: bool = True,
    session_mismatch: bool = False,
) -> dict:
    identity = {"thread_id": "thread-1", "turn_id": "turn-1"}
    command = {
        **identity,
        "item_id": "item-1",
        "type": "commandExecution",
        "source": "agent",
        "command": B5_RULE.command,
        "raw_output": "вывод команды из транспортного ответа",
    }
    if marked:
        command["command_kind"] = B5_RULE.command_kind
    events = [{**command, "phase": "started"}]
    if completed:
        events.append({**command, "phase": "completed", "exit_code": exit_code})
    return {
        **identity,
        "version": "v1",
        "session_id": "f" * 32 if session_mismatch else session_id,
        "run_id": run_id,
        "events": events,
    }


class Session:
    def __init__(
        self, workspace: Path, number: int, options: dict[str, Any], plan: dict
    ) -> None:
        self.session_id = f"{number:032x}"
        self.workspace = workspace
        self.options = options
        self.plan = plan
        self.calls: list[str] = []
        self.run_id: str | None = None
        self.task_id: str | None = None

    async def mount(self) -> dict:
        self.calls.append("mount")
        if paused := self.plan.get("pause_mount"):
            entered, release = paused
            entered.set()
            await release.wait()
        if self.options["protected_paths"]:
            assert self.options["protected_paths"] == ("input",)
            assert {path.name for path in (self.workspace / "input").iterdir()} == {
                "stats.py",
                "data.csv",
            }
        else:
            assert (self.workspace / "empty").is_dir()
            assert (self.workspace / "nested/bytes.bin").read_bytes() == FIXTURE
            assert set(path.name for path in self.workspace.iterdir()) == {
                "nested",
                "empty",
            }
        return {"state": "ready"}

    async def start_run(
        self, prompt: str, *, timeout_s: int, task_id: str, run_id: str
    ) -> dict:
        assert self.calls == ["mount"]
        assert prompt and timeout_s > 0
        self.calls.append("start")
        self.run_id, self.task_id = run_id, task_id
        if self.plan.get("unsafe"):
            (self.workspace / "intruder").symlink_to(self.workspace.parent)
        if self.plan.get("change_input") == "bytes":
            (self.workspace / "input/data.csv").write_bytes(b"another input")
        if self.plan.get("change_input") == "layout":
            (self.workspace / "input/child").mkdir()
        if self.plan.get("answer_directory"):
            (self.workspace / "answer.txt").mkdir()
        elif self.plan.get("answer", "ok") is not None:
            answer = self.plan.get("answer", "ok").encode()
            with self.options["spend_write"](len(answer)):
                (self.workspace / "answer.txt").write_bytes(answer)
        return {"run_id": run_id}

    async def events(self, run_id: str, *, timeout: float) -> AsyncIterator[dict]:
        assert self.calls == ["mount", "start"]
        assert run_id == self.run_id and timeout > 0
        self.calls.append("events")
        yield {"seq": 1, "type": "message", "text": "сырой текст чата"}
        yield {
            "seq": 2,
            "type": "tool",
            "tool": {
                "phase": "completed",
                "exit_code": 0,
                "raw_output": "вывод команды",
            },
        }
        if self.plan.get("stream_failed"):
            raise ClientError("events", "stream_incomplete")
        proof = self.plan.get("proof")
        evidence = (
            {
                "evidence_status": "complete",
                "evidence": b5_evidence(self.session_id, run_id, **proof),
            }
            if proof is not None
            else {}
        )
        if self.plan.get("legacy_proof"):
            evidence["evidence"]["codex_version"] = "0.159.3"
        else:
            evidence["harness_provenance"] = {
                "name": "codex",
                "version": "0.159.3",
                "commit": "01fc69f4026735edfdf6789820549727a4867b11",
            }
        yield {
            "seq": 3,
            "type": "result",
            "result": {
                "version": "v1",
                "session_id": self.session_id,
                "run_id": run_id,
                "task_id": self.task_id,
                "provider_profile": self.options["profile"],
                "execution_status": "success",
                "collection_status": "complete",
                "writers_stopped": True,
                "continuation_ready": True,
                "evidence_status": "not_required",
                **evidence,
                "errors": [],
                "trace_id": run_id,
                "model": "mock-codex",
                "provider_snapshot": {
                    "name": self.options["profile"],
                    "model": "mock-codex",
                    "endpoint": "http://mock-provider:8090",
                    "protocol": "responses",
                    "auth": "none",
                    "api_key_env": None,
                    "timeout_s": 15,
                    "output_limit": 1024,
                    "budget_mechanism": "mock-utf8-quarter-v1",
                    "budget_mode": "strict",
                    "enabled": True,
                },
                "evidence": evidence.get("evidence"),
                "started_at": mounted_batch.now(),
                "finished_at": mounted_batch.now(),
                "duration_s": 1,
                "last_seq": 3,
                "tokens": {
                    "limit": 30000,
                    "mode": "strict",
                    "output_limit": 1024,
                    "over_target": False,
                    "reserved": 0,
                    "actual": 123,
                    "input": 100,
                    "output": 23,
                    "cached": 0,
                    "unknown_reason": None,
                },
                "provenance": {
                    "codex_version": "0.159.3",
                    "commit": "01fc69f4026735edfdf6789820549727a4867b11",
                    "image_digest": "sha256:" + "a" * 64,
                    "architecture": "arm64",
                    "origin": "source_build",
                },
                **self.plan.get("result_overrides", {}),
            },
        }

    async def close(self) -> CloseReport:
        self.calls.append("close")
        (self.workspace.parent / "closed").touch()
        return self.plan.get(
            "close", CloseReport({"cleanup_status": "success"}, None, True, True)
        )


class Client:
    def __init__(self, *plans: dict) -> None:
        self.plans = plans
        self.opened = 0
        self.sessions: list[Session] = []

    async def __aenter__(self) -> Client:
        self.opened += 1
        return self

    async def __aexit__(self, *_: object) -> None:
        assert all(session.calls[-1] == "close" for session in self.sessions)

    def session(self, directory: Path, **options: Any) -> Session:
        number = len(self.sessions)
        plan = self.plans[number] if number < len(self.plans) else {}
        assert options["mode"] == "rw"
        assert options["write_limit"] > len(FIXTURE)
        session = Session(directory, number + 1, options, plan)
        self.sessions.append(session)
        return session


def run(
    client: Client, results: Path, *tasks: Task, smoke: bool = False, **limits: int
) -> tuple[Path, dict]:
    return asyncio.run(
        run_mounted_batch(
            client, profile="mock", results=results, tasks=tasks, smoke=smoke, **limits
        )
    )


def test_mounted_batch_uses_one_client_and_fresh_worktrees(tmp_path: Path) -> None:
    first = task(tmp_path, "B1.9")
    second = task(tmp_path, "B2.7")
    client = Client({"answer": None})
    path, report = run(client, tmp_path / "results", first, second)
    assert client.opened == 1 and len(client.sessions) == 2
    assert json.loads(path.read_text(encoding="utf-8")) == report
    assert report["version"] == "v1"
    rows = report["tasks"]
    assert "mode" not in report and all("smoke_status" not in row for row in rows)
    assert [row["task_id"] for row in rows] == ["B1.9", "B2.7"]
    assert [row["checker_status"] for row in rows] == ["failed", "passed"]
    assert len({row["session_id"] for row in rows}) == 2
    assert len({row["run_id"] for row in rows}) == 2
    assert report["evaluated"] == 2 and report["wrong_answers"] == 1
    assert report["technical_skips"] == 0 and not report["success"]
    for row in rows:
        workdir = path.parent / row["artifact_path"]
        assert (workdir / "nested/bytes.bin").read_bytes() == FIXTURE
        trace = (path.parent / row["trace_path"]).read_text(encoding="utf-8")
        assert "сырой текст чата" not in trace and "вывод команды" not in trace
        assert json.loads(trace)["events"][1]["tool"]["exit_code"] == 0


@pytest.mark.parametrize(
    ("smoke", "changes", "message"),
    [
        (False, {"timeout_s": 601}, r"Задача B2\.9 не соответствует схеме запуска v1"),
        (
            True,
            {"answer_file": ".git/answer.txt"},
            r"Задача B2\.9 задаёт недоступный путь ответа",
        ),
    ],
)
def test_direct_batch_rejects_later_invalid_task_before_opening_client(
    tmp_path: Path, smoke: bool, changes: dict[str, Any], message: str
) -> None:
    first = task(tmp_path, "B1.9")
    invalid = replace(task(tmp_path, "B2.9"), **changes)
    client = Client()
    results = tmp_path / "results"

    with pytest.raises(CatalogError, match=message):
        run(client, results, first, invalid, smoke=smoke)

    assert client.opened == 0
    assert not results.exists()


@pytest.mark.parametrize(
    "status_overrides",
    [{}, {"writers_stopped": "true"}, {"task_id": "B9.9"}],
)
def test_operator_interrupt_closes_active_run_and_saves_partial_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status_overrides: dict[str, Any]
) -> None:
    async def scenario() -> None:
        waiting = asyncio.Event()
        original_events = Session.events

        async def events(
            session: Session, run_id: str, *, timeout: float
        ) -> AsyncIterator[dict]:
            if session.plan.get("wait_for_interrupt"):
                session.calls.append("events")
                yield {"seq": 1, "type": "message", "text": "Начат запуск"}
                waiting.set()
                await asyncio.Future()
            else:
                async for event in original_events(session, run_id, timeout=timeout):
                    yield event

        async def run_status(session: Session, run_id: str) -> dict:
            assert session.calls == ["mount", "start", "events", "close"]
            assert run_id == session.run_id
            return {
                "result": {
                    "version": "v1",
                    "session_id": session.session_id,
                    "run_id": run_id,
                    "task_id": session.task_id,
                    "provider_profile": "mock",
                    "execution_status": "cancelled",
                    "writers_stopped": True,
                    "continuation_ready": False,
                    "collection_status": "complete",
                    "evidence_status": "not_required",
                    "errors": [],
                    "tokens": {},
                    "provenance": {},
                    "last_seq": 3,
                    **status_overrides,
                }
            }

        monkeypatch.setattr(Session, "events", events)
        monkeypatch.setattr(Session, "run_status", run_status, raising=False)
        client = Client({}, {"wait_for_interrupt": True})
        tasks = tuple(task(tmp_path, f"B{i}.9") for i in (1, 2, 3))
        batch = asyncio.create_task(
            run_mounted_batch(
                client, profile="mock", results=tmp_path / "results", tasks=tasks
            )
        )
        await waiting.wait()
        batch.cancel()
        path, report = await batch

        assert len(client.sessions) == 2
        assert report == json.loads(path.read_text(encoding="utf-8"))
        assert report["interrupted"] and not report["success"]
        assert report["evaluated"] == 1 and report["technical_skips"] == 2
        completed, interrupted, pending = report["tasks"]
        assert completed["checker_status"] == "passed"
        assert interrupted["cleanup_status"] == "success"
        assert interrupted["checker_status"] == "not_run_execution_failed"
        assert not (tasks[1].directory / "checker-ran").exists()
        assert pending["run_id"] is None
        assert pending["skip_reason"] == interrupted["skip_reason"]
        trace = json.loads((path.parent / interrupted["trace_path"]).read_text())
        errors = [error["code"] for error in interrupted["errors"]]
        if status_overrides:
            assert interrupted["result"] is None
            assert errors == ["operator_interrupted", "invalid_result"]
            assert trace["events"] == [{"seq": 1, "type": "message"}]
        else:
            assert interrupted["result"]["execution_status"] == "cancelled"
            assert errors == ["operator_interrupted"]
            assert trace["events"][-1] == {"seq": 3, "type": "result"}

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


@pytest.mark.parametrize("failure", ["provider", "cleanup", "model"])
def test_parallel_batch_drains_existing_peer_without_admitting_next_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    async def scenario() -> None:
        peer_started = asyncio.Event()
        first_closing = asyncio.Event()
        peer_closed = asyncio.Event()
        release = asyncio.Event()
        original_events, original_close = Session.events, Session.close

        async def events(
            session: Session, run_id: str, *, timeout: float
        ) -> AsyncIterator[dict]:
            if session.plan.get("first"):
                await peer_started.wait()
            else:
                peer_started.set()
                await first_closing.wait()
            async for event in original_events(session, run_id, timeout=timeout):
                yield event

        async def close(session: Session) -> CloseReport:
            if session.plan.get("first"):
                first_closing.set()
                if failure in {"provider", "model"}:
                    await release.wait()
            report = await original_close(session)
            if not session.plan.get("first"):
                peer_closed.set()
            return report

        monkeypatch.setattr(Session, "events", events)
        monkeypatch.setattr(Session, "close", close)
        first_plan: dict[str, Any] = {"first": True}
        peer_plan: dict[str, Any] = {}
        if failure == "provider":
            first_plan["result_overrides"] = {
                "execution_status": "provider_error",
                "continuation_ready": False,
                "errors": [
                    {"stage": "provider", "code": "provider_error", "message": "quota"}
                ],
            }
        elif failure == "model":
            first_plan["result_overrides"] = {"observed_model": "first-model"}
            peer_plan["result_overrides"] = {"observed_model": "different-model"}
        else:
            first_plan["close"] = CloseReport(
                {"cleanup_status": "failed"},
                ClientError("cleanup", "cleanup_unconfirmed"),
                True,
                True,
            )
        client = Client(first_plan, peer_plan)
        tasks = tuple(task(tmp_path, f"B{index}.9") for index in (1, 2, 3))
        batch = asyncio.create_task(
            run_mounted_batch(
                client,
                profile="mock",
                results=tmp_path / "results",
                tasks=tasks,
                jobs=2,
            )
        )
        await peer_closed.wait()
        # Если допуск закрывается только после cleanup первой попытки, тут появится третья.
        await asyncio.sleep(0)
        assert len(client.sessions) == 2
        release.set()
        path, report = await batch
        assert report == json.loads(path.read_bytes())
        assert report["jobs"] == report["stopped_after"] == 2
        first, peer, pending = report["tasks"]
        assert [row["task_id"] for row in report["tasks"]] == [
            entry.id for entry in tasks
        ]
        assert (
            first["run_id"] != peer["run_id"]
            and first["session_id"] != peer["session_id"]
        )
        assert first["trace_path"] and peer["trace_path"]
        assert (
            peer["checker_status"] == "passed" and peer["cleanup_status"] == "success"
        )
        assert pending["run_id"] is None and not report["success"]
        if failure == "model":
            assert peer["errors"][0]["code"] == "model_version_changed"
        assert len(client.sessions) == 2
        validate_mounted_report(report)
        with pytest.raises(ContractError, match="после остановки"):
            validate_mounted_report({**report, "stopped_after": 1})
        with pytest.raises(ContractError, match="не образуют начальный отрезок"):
            validate_mounted_report(
                {**report, "tasks": [first, pending, peer], "stopped_after": 3}
            )
        if failure == "cleanup":
            assert (
                first["checker_status"] == "passed"
                and first["cleanup_status"] == "failed"
            )
            serial = {
                key: value
                for key, value in report.items()
                if key not in {"jobs", "stopped_after"}
            }
            with pytest.raises(ContractError, match="после ошибки очистки"):
                validate_mounted_report(serial)

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


def test_parallel_batch_interrupt_closes_and_preserves_every_started_peer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        both_started = asyncio.Event()
        started = 0

        async def events(
            session: Session, run_id: str, *, timeout: float
        ) -> AsyncIterator[dict]:
            nonlocal started
            session.calls.append("events")
            started += 1
            if started == 2:
                both_started.set()
            await asyncio.Future()
            yield {}

        async def run_status(_session: Session, _run_id: str) -> dict:
            return {"result": None}

        monkeypatch.setattr(Session, "events", events)
        monkeypatch.setattr(Session, "run_status", run_status, raising=False)
        client = Client()
        tasks = tuple(task(tmp_path, f"B{index}.9") for index in (1, 2, 3))
        batch = asyncio.create_task(
            run_mounted_batch(
                client,
                profile="mock",
                results=tmp_path / "results",
                tasks=tasks,
                jobs=2,
            )
        )
        await both_started.wait()
        batch.cancel()
        _, report = await batch
        assert report["interrupted"] and report["stopped_after"] == 2
        assert len(client.sessions) == 2
        for row in report["tasks"][:2]:
            assert row["run_id"] and row["trace_path"]
            assert row["cleanup_status"] == "success"
            assert row["errors"][0]["code"] == "operator_interrupted"
        assert report["tasks"][2]["run_id"] is None
        validate_mounted_report(report)

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


def test_slow_checker_allows_peer_io_and_drains_before_finalizing_on_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        peer_progress = asyncio.Event()
        finish = Event()
        checker = mounted_batch.run_checker
        stream = Session.events
        first, peer = (task(tmp_path, f"B{index}.9") for index in (1, 2))

        def delayed(*args: Any, **kwargs: Any) -> dict:
            if args[0].id == first.id:
                loop.call_soon_threadsafe(entered.set)
                assert finish.wait(3), "Чекер заблокировал цикл операций клиента"
            return checker(*args, **kwargs)

        async def events(
            session: Session, run_id: str, *, timeout: float
        ) -> AsyncIterator[dict]:
            if session.task_id == peer.id:
                await entered.wait()
                peer_progress.set()
            async for event in stream(session, run_id, timeout=timeout):
                yield event

        monkeypatch.setattr(mounted_batch, "run_checker", delayed)
        monkeypatch.setattr(Session, "events", events)
        batch = asyncio.create_task(
            run_mounted_batch(
                Client(),
                profile="mock",
                results=tmp_path / "results",
                tasks=(first, peer),
                jobs=2,
            )
        )
        try:
            await peer_progress.wait()
            assert not finish.is_set()
            batch.cancel()
            await asyncio.sleep(0)
            assert not batch.done()
        finally:
            finish.set()
        path, report = await batch
        validate_mounted_report(report)
        assert report["interrupted"]
        first_row = report["tasks"][0]
        assert (
            first_row["trace_path"]
            and (path.parent / first_row["trace_path"]).is_file()
        )
        assert (first.directory / "checker-ran").is_file()

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


@pytest.mark.parametrize("clean", [True, False])
def test_recovery_admission_waits_for_confirmed_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, clean: bool
) -> None:
    async def scenario() -> None:
        waiting = asyncio.Event()
        peer_started = asyncio.Event()
        peer_closed = asyncio.Event()
        release = asyncio.Event()
        close = Session.close
        stream = Session.events
        first, peer, third = (task(tmp_path, f"B{index}.9") for index in (1, 2, 3))

        async def events(
            session: Session, run_id: str, *, timeout: float
        ) -> AsyncIterator[dict]:
            if session.task_id == first.id:
                await peer_started.wait()
            elif session.task_id == peer.id:
                peer_started.set()
                await waiting.wait()
            async for event in stream(session, run_id, timeout=timeout):
                yield event

        async def close_after_check(session: Session) -> CloseReport:
            if session.task_id == first.id:
                waiting.set()
                await release.wait()
            report = await close(session)
            if session.task_id == peer.id:
                peer_closed.set()
            return report

        monkeypatch.setattr(Session, "close", close_after_check)
        monkeypatch.setattr(Session, "events", events)
        client = Client(
            {
                "result_overrides": {
                    "execution_status": "budget_exceeded",
                    "errors": [
                        {
                            "stage": "execution",
                            "code": "transport_error",
                            "message": "EOF",
                        },
                        {
                            "stage": "provider",
                            "code": "budget_exceeded",
                            "message": "Budget",
                        },
                    ],
                    "proxy_closed": True,
                    "harness_released": True,
                    "continuation_ready": False,
                },
                "close": CloseReport(
                    {"cleanup_status": "success" if clean else "failed"},
                    None,
                    True,
                    True,
                ),
            }
        )
        batch = asyncio.create_task(
            run_mounted_batch(
                client,
                profile="mock",
                results=tmp_path / "results",
                tasks=(first, peer, third),
                jobs=2,
                allow_recovery=True,
            )
        )
        try:
            await waiting.wait()
            await peer_closed.wait()
            await asyncio.sleep(0.05)
            assert len(client.sessions) == 2
        finally:
            release.set()
        _, report = await batch
        validate_mounted_report(report)
        assert len(client.sessions) == (3 if clean else 2)
        assert report["tasks"][0]["checker_status"] == "not_run_execution_failed"
        assert report["tasks"][1]["checker_status"] == "passed"
        assert report["tasks"][2]["checker_status"] == (
            "passed" if clean else "not_run"
        )

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


@pytest.mark.parametrize(
    ("stage", "code", "released", "continues"),
    [
        ("execution", "timeout", True, True),
        ("provider", "upstream_generation_timeout", True, True),
        ("provider", "timeout", True, False),
        ("collection", "timeout", True, False),
        ("provider", "upstream_generation_timeout", False, False),
    ],
)
def test_fresh_mounted_batch_counts_only_confirmed_generation_timeouts(
    tmp_path: Path, stage: str, code: str, released: bool, continues: bool
) -> None:
    first, peer = (task(tmp_path, f"B{index}.9") for index in (1, 2))
    client = Client(
        {
            "result_overrides": {
                "execution_status": "timeout",
                "errors": [{"stage": stage, "code": code, "message": "Deadline"}],
                "proxy_closed": True,
                "harness_released": released,
                "continuation_ready": False,
            }
        }
    )
    _, report = run(client, tmp_path / "results", first, peer, allow_recovery=True)
    validate_mounted_report(report)
    first_row, peer_row = report["tasks"]
    assert first_row["checker_status"] == "not_run_execution_failed"
    assert mounted_batch.measured_timeout(first_row) == (code if continues else None)
    assert peer_row["checker_status"] == ("passed" if continues else "not_run")
    assert len(client.sessions) == (2 if continues else 1)


def test_generation_timeout_does_not_override_protected_input_violation(
    tmp_path: Path,
) -> None:
    client = Client(
        {
            "change_input": "bytes",
            "result_overrides": {
                "execution_status": "timeout",
                "errors": [
                    {"stage": "execution", "code": "timeout", "message": "Deadline"}
                ],
                "proxy_closed": True,
                "harness_released": True,
                "continuation_ready": False,
            },
        }
    )
    _, report = run(client, tmp_path / "results", b5_task(), allow_recovery=True)
    validate_mounted_report(report)
    row = report["tasks"][0]
    assert row["checker_status"] == "not_run_evidence_incomplete"
    assert mounted_batch.measured_timeout(row) is None


def test_independent_server_cleanup_error_keeps_checker_verdict(tmp_path: Path) -> None:
    first = task(tmp_path, "B1.9")
    second = task(tmp_path, "B2.7")
    close = CloseReport(
        {"cleanup_status": "failed"},
        ClientError("cleanup", "cleanup_unconfirmed"),
        True,
        True,
    )
    client = Client({"close": close})
    _, report = run(client, tmp_path / "results", first, second)
    assert len(client.sessions) == 1
    completed, pending = report["tasks"]
    assert completed["cleanup_status"] == "failed"
    assert completed["files_status"] == "confirmed"
    assert completed["checker_status"] == "passed"
    assert (first.directory / "checker-ran").exists()
    assert pending["run_id"] is None and "cleanup_failed" in pending["skip_reason"]
    assert not report["success"]


@pytest.mark.parametrize(
    ("plan", "files_status"),
    [
        ({"result_overrides": {"writers_stopped": False}}, "unconfirmed"),
        ({"result_overrides": {"collection_status": "incomplete"}}, "unconfirmed"),
        (
            {"close": CloseReport({"cleanup_status": "success"}, None, False, True)},
            "unconfirmed",
        ),
        (
            {"close": CloseReport({"cleanup_status": "success"}, None, True, False)},
            "unconfirmed",
        ),
        ({"unsafe": True}, "unsafe"),
        ({"stream_failed": True}, "unconfirmed"),
        ({"result_overrides": {"session_id": "f" * 32}}, "unconfirmed"),
        ({"result_overrides": {"run_id": "f" * 32}}, "unconfirmed"),
        ({"result_overrides": {"task_id": "B1.0"}}, "unconfirmed"),
    ],
)
def test_unproven_worktree_does_not_reach_trusted_checker(
    tmp_path: Path, plan: dict, files_status: str
) -> None:
    first = task(tmp_path, "B1.9")
    _, report = run(Client(plan), tmp_path / "results", first)
    assert not (first.directory / "checker-ran").exists()
    row = report["tasks"][0]
    assert row["files_status"] == files_status
    assert row["checker_status"] == "not_run_collection_failed"
    assert report["technical_skips"] == 1 and report["wrong_answers"] == 0


def test_b5_protects_input_and_skips_without_attestation(tmp_path: Path) -> None:
    first = b5_task()
    client = Client({"result_overrides": {"evidence_status": "incomplete"}})
    _, report = run(client, tmp_path / "results", first)
    assert client.sessions[0].options["protected_paths"] == ("input",)
    row = report["tasks"][0]
    assert row["files_status"] == "confirmed"
    assert row["evidence_status"] == "incomplete"
    assert row["checker_status"] == "not_run_evidence_incomplete"


@pytest.mark.parametrize(
    ("proof", "change_input", "checker_status"),
    [
        ({}, None, "passed"),
        ({"exit_code": 1}, None, "failed"),
        ({"marked": False}, None, "failed"),
        ({"completed": False}, None, "not_run_evidence_incomplete"),
        ({"session_mismatch": True}, None, "not_run_evidence_incomplete"),
        ({}, "bytes", "not_run_evidence_incomplete"),
        ({}, "layout", "not_run_evidence_incomplete"),
    ],
)
def test_b5_combines_trusted_command_proof_and_local_protection(
    tmp_path: Path, proof: dict, change_input: str | None, checker_status: str
) -> None:
    client = Client({"proof": proof, "change_input": change_input, "answer": "11"})
    path, report = run(client, tmp_path / "results", b5_task())
    row = report["tasks"][0]
    assert row["files_status"] == "confirmed"
    assert row["checker_status"] == checker_status
    assert report["technical_skips"] == (
        checker_status == "not_run_evidence_incomplete"
    )
    assert report["wrong_answers"] == (checker_status == "failed")
    assert report["success"] == (checker_status == "passed")
    assert "raw_output" not in path.read_text(encoding="utf-8")
    assert B5_RULE.command not in path.read_text(encoding="utf-8")


def test_b5_rejects_a_bad_manifest_before_opening_a_session(tmp_path: Path) -> None:
    first = b5_task()
    file, *following = first.fixture_files
    broken = replace(first, fixture_files=(replace(file, sha256="f" * 64), *following))
    client = Client()
    _, report = run(client, tmp_path / "results", broken)
    assert client.sessions == []
    assert report["tasks"][0]["checker_status"] == "not_run_evidence_incomplete"


def test_b5_does_not_grade_a_current_run_with_legacy_proof(tmp_path: Path) -> None:
    client = Client({"proof": {}, "legacy_proof": True, "answer": "11"})
    _, report = run(client, tmp_path / "results", b5_task())
    assert report["tasks"][0]["checker_status"] == "not_run_evidence_incomplete"


def test_not_enough_space_for_attempt_preserves_all_report_rows(tmp_path: Path) -> None:
    results = tmp_path / "results"
    first = task(tmp_path, "B1.9")
    second = task(tmp_path, "B2.7")
    client = Client()
    limit = report_reserve_bytes(2) + RUN_RESERVE_BYTES - 1
    path, report = run(client, results, first, second, storage_limit=limit)
    assert path.is_file() and len(report["tasks"]) == 2
    assert client.sessions == []
    for row in report["tasks"]:
        assert row["run_id"] is None
        assert "storage_budget_exceeded" in row["skip_reason"]
    assert not list(results.glob("*.reserve"))


def test_parallel_reservations_share_one_budget(tmp_path: Path) -> None:
    async def scenario() -> None:
        entered, release = asyncio.Event(), asyncio.Event()
        client = Client({"pause_mount": (entered, release)})
        tasks = tuple(task(tmp_path, f"B{index}.9") for index in (1, 2, 3))
        batch = asyncio.create_task(
            run_mounted_batch(
                client,
                profile="mock",
                results=tmp_path / "results",
                tasks=tasks,
                jobs=2,
                storage_limit=report_reserve_bytes(3) + RUN_RESERVE_BYTES,
            )
        )
        await entered.wait()
        await asyncio.sleep(0)
        release.set()
        _, report = await batch
        assert len(client.sessions) == 1 and report["stopped_after"] == 2
        completed, rejected, pending = report["tasks"]
        assert completed["checker_status"] == "passed"
        assert (
            rejected["run_id"] is None
            and rejected["errors"][0]["code"] == "storage_budget_exceeded"
        )
        assert pending["run_id"] is None and not pending["errors"]
        validate_mounted_report(report)

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


def test_next_attempt_cannot_displace_saved_results(tmp_path: Path) -> None:
    results = tmp_path / "results"
    first = task(tmp_path, "B1.9")
    second = task(tmp_path, "B2.7")
    client = Client()
    limit = report_reserve_bytes(2) + RUN_RESERVE_BYTES
    path, report = run(client, results, first, second, storage_limit=limit)
    completed, pending = report["tasks"]
    assert len(client.sessions) == 1 and completed["checker_status"] == "passed"
    assert (
        pending["run_id"] is None
        and "storage_budget_exceeded" in pending["skip_reason"]
    )
    first_report = path.read_bytes()
    fresh_path, fresh = run(Client(), results, first)
    assert fresh["success"] and fresh_path != path
    assert path.read_bytes() == first_report


def test_two_batches_cannot_spend_the_same_live_worktree_reserve(
    tmp_path: Path,
) -> None:
    results = tmp_path / "results"
    first = task(tmp_path, "B1.9")
    second = task(tmp_path, "B2.7")
    limit = 2 * report_reserve_bytes(1) + RUN_RESERVE_BYTES
    options = {"profile": "mock", "results": results, "storage_limit": limit}

    async def scenario() -> None:
        entered, release = asyncio.Event(), asyncio.Event()
        writer = Client({"pause_mount": (entered, release)})
        competitor = Client()
        active = asyncio.create_task(
            run_mounted_batch(writer, tasks=(first,), **options)
        )
        try:
            await asyncio.wait_for(entered.wait(), 2)
            _, competing = await run_mounted_batch(
                competitor, tasks=(second,), **options
            )
            assert competitor.sessions == []
            assert competing["tasks"][0]["run_id"] is None
            assert "storage_budget_exceeded" in competing["tasks"][0]["skip_reason"]
        finally:
            release.set()
            _, completed = await active
        assert completed["success"]
        assert len(writer.sessions) == 1
        assert Storage(results, limit).used() <= limit
        _, fresh = await run_mounted_batch(competitor, tasks=(second,), **options)
        assert fresh["success"]

    asyncio.run(scenario())


def test_smoke_does_not_submit_b6_to_checker_or_require_b5_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def forbidden_checker(*_: object, **__: object) -> None:
        pytest.fail("Smoke запустил чекер качества")

    monkeypatch.setattr(mounted_batch, "run_checker", forbidden_checker)
    first = b5_task()
    second = task(tmp_path, "B6.1")
    client = Client({"result_overrides": {"evidence_status": "incomplete"}})
    path, report = run(client, tmp_path / "results", first, second, smoke=True)
    assert json.loads(path.read_text(encoding="utf-8")) == report
    assert report["mode"] == "smoke" and report["success"]
    assert (
        report["evaluated"] == report["wrong_answers"] == report["technical_skips"] == 0
    )
    assert [row["smoke_status"] for row in report["tasks"]] == ["passed", "passed"]
    assert all(row["checker_status"] == "not_run" for row in report["tasks"])
    assert report["tasks"][0]["evidence_status"] == "incomplete"
    assert client.sessions[0].options["protected_paths"] == ("input",)


@pytest.mark.parametrize("answer", [{"answer": None}, {"answer_directory": True}])
def test_smoke_requires_a_regular_answer_file_and_continues_the_set(
    tmp_path: Path, answer: dict
) -> None:
    first, second = task(tmp_path, "B1.9"), task(tmp_path, "B2.9")
    client = Client(answer)
    _, report = run(client, tmp_path / "results", first, second, smoke=True)
    assert [row["smoke_status"] for row in report["tasks"]] == ["failed", "passed"]
    assert not report["success"]
    assert report["wrong_answers"] == report["technical_skips"] == 0


@pytest.mark.parametrize(
    "failure",
    [
        {"result_overrides": {"writers_stopped": False}},
        {"result_overrides": {"errors": [{"code": "token_accounting_unavailable"}]}},
        {"close": CloseReport({"cleanup_status": "failed"}, None, True, True)},
        {"unsafe": True},
    ],
)
def test_smoke_reports_infrastructure_failure_even_when_answer_exists(
    tmp_path: Path, failure: dict
) -> None:
    first, second = task(tmp_path, "B1.9"), task(tmp_path, "B2.9")
    client = Client(failure)
    _, report = run(client, tmp_path / "results", first, second, smoke=True)
    assert len(client.sessions) == 1
    assert [row["smoke_status"] for row in report["tasks"]] == [
        "technical_skip",
        "not_run",
    ]
    assert report["technical_skips"] == 2 and not report["success"]


def test_smoke_requires_successful_turn_even_if_answer_exists(tmp_path: Path) -> None:
    first = task(tmp_path, "B1.9")
    client = Client({"result_overrides": {"execution_status": "budget_exceeded"}})
    _, report = run(client, tmp_path / "results", first, smoke=True)
    assert report["tasks"][0]["smoke_status"] == "failed"
    assert report["technical_skips"] == 0 and not report["success"]

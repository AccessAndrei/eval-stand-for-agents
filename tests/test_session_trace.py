import asyncio
import json
import os
import stat
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from services.common.storage import Storage, StorageBudgetExceeded
from services.gateway.session_trace import MAX_RECORD_BYTES, SessionTrace
from tests.test_gateway_sessions import (
    OPEN_A,
    PROOF_A,
    SESSION_A,
    TOKEN,
    Dependencies,
    app,
)

SESSION = "a" * 32
RUN = "b" * 32


def _read_trace(trace: SessionTrace, session_id: str = SESSION) -> list[dict]:
    path = trace.root / f"{session_id}.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_trace_records_only_allowlisted_metadata(tmp_path: Path) -> None:
    trace = SessionTrace(Storage(tmp_path, 1_000_000))
    trace.reserve(SESSION, RUN)
    assert not trace.record("../../private", "session_open", outcome="success")
    assert not trace.record(SESSION, "arbitrary-input", outcome="success")
    assert trace.record(
        SESSION,
        "llm_usage",
        run_id=RUN,
        task_id="B1.1",
        outcome="raw tool output and secrets",
        started=time.monotonic() - 0.1,
        tokens={
            "actual": None,
            "input": 4,
            "output": True,
            "cached": 0,
            "unknown_reason": "private provider reply",
            "prompt": "secret prompt",
        },
    )
    persisted = trace.root / f"{SESSION}.jsonl"
    assert stat.S_IMODE(trace.root.stat().st_mode) == 0o700
    assert stat.S_IMODE(persisted.stat().st_mode) == 0o600
    (entry,) = _read_trace(trace)
    assert entry["session_id"] == SESSION
    assert entry["run_id"] == entry["trace_id"] == RUN
    assert entry["task_id"] == "B1.1"
    assert entry["outcome"] == "unknown"
    assert entry["duration_s"] >= 0.1
    assert entry["started_at"] < entry["timestamp"]
    assert entry["tokens"] == {
        "actual": None,
        "input": 4,
        "output": None,
        "cached": 0,
        "unknown_reason": "unconfirmed",
    }
    assert not any(word in persisted.read_text() for word in ("secret", "private"))


def test_trace_repairs_partial_line_and_deduplicates_result_after_restart(
    tmp_path: Path,
) -> None:
    trace = SessionTrace(Storage(tmp_path, 1_000_000))
    trace.reserve(SESSION, RUN)
    assert trace.record(SESSION, "run_start", run_id=RUN, outcome="started")
    with (trace.root / f"{SESSION}.jsonl").open("ab") as output:
        output.write(b'{"operation":"run_result"')
    result = {
        "session_id": SESSION,
        "run_id": RUN,
        "execution_status": "cancelled",
        "started_at": "2026-12-03T12:00:00+00:00",
        "finished_at": "2026-12-03T12:00:01.100000+00:00",
        "duration_s": 1.1,
        "tokens": {"actual": 12, "input": 10, "output": 2},
        "evidence": {"stdout": "secret file contents"},
    }

    def replay(_: int) -> bool:
        return SessionTrace(Storage(tmp_path, 1_000_000)).record_result(result)

    with ThreadPoolExecutor(max_workers=4) as executor:
        assert all(executor.map(replay, range(4)))
    start, terminal = _read_trace(trace)
    assert start["phase"] == "start"
    assert terminal["operation"] == "run_result"
    assert terminal["outcome"] == "cancelled"
    assert terminal["timestamp"] == result["finished_at"]
    assert terminal["duration_s"] == 1.1
    assert terminal["tokens"]["actual"] == 12
    assert "evidence" not in terminal


def test_trace_preserves_reserved_storage(tmp_path: Path) -> None:
    disk = Storage(tmp_path, 10_000)
    reserve = disk.reserve("authoritative-result", 9_900)
    trace = SessionTrace(disk)
    with pytest.raises(StorageBudgetExceeded):
        trace.reserve(SESSION)
    assert not trace.root.exists()
    assert reserve.stat().st_size == 9_900


def test_tool_snapshot_uses_reserved_space_and_warns_when_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    disk = Storage(tmp_path, 1_000_000)
    trace = SessionTrace(disk)
    trace.reserve(SESSION, RUN)
    used = Mock(wraps=disk.used)
    monkeypatch.setattr(disk, "used", used)
    batch = [
        ("tool_command", "started", "private item identifier", None),
        (
            "tool_command",
            "completed",
            "private item identifier",
            time.monotonic() - 0.1,
        ),
    ]
    assert trace.record_tools(SESSION, run_id=RUN, outcomes=batch)
    used.assert_not_called()
    start, finish = _read_trace(trace)
    assert start["tool_id"] == finish["tool_id"]
    assert start["tool_id"] != batch[0][2]
    assert len(start["tool_id"]) == 64
    assert start["duration_s"] is None and finish["duration_s"] >= 0.1
    assert finish["duration_source"] == "gateway_observed"
    reserve = next(tmp_path.glob("gateway-trace-reservation-*.reserve"))
    reserve.write_bytes(b"")
    assert not trace.record_tools(SESSION, run_id=RUN, outcomes=batch)
    assert not trace.record_tools(SESSION, run_id=RUN, outcomes=batch)
    assert len(_read_trace(trace)) == len(batch)
    assert caplog.text.count("Достигнута квота тома Gateway для JSONL-трейса") == 1
    assert "operation=tool_command" in caplog.text


def test_startup_releases_only_reserves_without_current_receipts(
    tmp_path: Path,
) -> None:
    trace = SessionTrace(Storage(tmp_path, 1_000_000))
    trace.reserve(SESSION)
    trace.reserve(SESSION, RUN)
    sessions = tmp_path / "sessions"
    runs = tmp_path / "runs"
    receipt = runs / RUN / "receipt.json"
    receipt.parent.mkdir(parents=True)
    receipt.write_text("malformed receipt")
    trace.prune_orphans(sessions, runs)
    traces = list(tmp_path.glob("gateway-trace-reservation-*.reserve"))
    assert len(traces) == 1 and traces[0].name.endswith(f"{SESSION}-{RUN}.reserve")


def test_closed_session_trace_is_recovered_once_before_releasing_reserve(
    tmp_path: Path,
) -> None:
    disk = Storage(tmp_path, 1_000_000)
    trace = SessionTrace(disk)
    trace.reserve(SESSION)
    assert trace.record(SESSION, "session_close", outcome="started")
    closed_at = time.time()
    restarted = SessionTrace(disk)
    restarted.recover_closed(SESSION, closed_at=closed_at)
    restarted.recover_closed(SESSION, closed_at=closed_at)
    start, finish = _read_trace(trace)
    assert (start["outcome"], finish["outcome"]) == ("started", "success")
    assert finish["duration_s"] is None
    assert not list(tmp_path.glob("gateway-trace-reservation-*.reserve"))


def test_fsync_failure_for_one_session_is_retried_after_another_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disk = Storage(tmp_path, 1_000_000)
    trace = SessionTrace(disk)
    trace.reserve(SESSION, RUN)
    result = {"session_id": SESSION, "run_id": RUN, "execution_status": "success"}
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", Mock(side_effect=(None, OSError())))
        assert not trace.record_result(result)

    other_session = "c" * 32
    trace.reserve(other_session)
    assert trace.record(other_session, "session_open", outcome="success")

    with monkeypatch.context() as patch:
        sync = Mock(wraps=os.fsync)
        patch.setattr(os, "fsync", sync)
        assert trace.record_result(result)
        assert sync.call_count > 0
    assert len(_read_trace(trace)) == 1


def test_nonterminal_rows_preserve_credit_for_successful_close_and_run_result(
    tmp_path: Path,
) -> None:
    trace = SessionTrace(Storage(tmp_path, 1_000_000))
    trace.reserve(SESSION)
    trace.reserve(SESSION, RUN)
    for path in tmp_path.glob("gateway-trace-reservation-*.reserve"):
        os.truncate(path, MAX_RECORD_BYTES)

    assert not trace.record(SESSION, "session_tunnel", outcome="success")
    assert not trace.record(SESSION, "session_close", outcome="failed")
    assert not trace.record_tools(
        SESSION, run_id=RUN, outcomes=[("tool_command", "started", None, None)]
    )
    assert trace.record_result(
        {"session_id": SESSION, "run_id": RUN, "execution_status": "success"}
    )
    assert trace.record(SESSION, "session_close", outcome="success")
    assert [row["operation"] for row in _read_trace(trace)] == [
        "run_result",
        "session_close",
    ]


def test_interrupted_result_keeps_unknown_runtime_and_dedup_at_quota(
    tmp_path: Path,
) -> None:
    disk = Storage(tmp_path, 1_000_000)
    trace = SessionTrace(disk)
    trace.reserve(SESSION, RUN)
    result = {
        "session_id": SESSION,
        "run_id": RUN,
        "execution_status": "interrupted",
        "started_at": "2026-12-03T11:00:00+00:00",
        "finished_at": "2026-12-03T12:00:00+00:00",
        "duration_s": 0.1,
    }
    assert trace.record_result(result)
    trace.release(SESSION, RUN)
    disk.limit = disk.used()
    assert SessionTrace(disk).record_result(result)
    (entry,) = _read_trace(trace)
    assert entry["started_at"] == result["started_at"]
    assert entry["duration_s"] is None
    assert entry["tokens"]["actual"] is None
    assert entry["tokens"]["unknown_reason"] == "unconfirmed"


def test_api_records_only_accepted_no_turn_session(tmp_path: Path) -> None:
    async def scenario() -> None:
        application = app(Dependencies(tmp_path))
        application.freeze()
        trace = SessionTrace(Storage(tmp_path, 8_000_000))

        async def send(
            method: str, path: str, *, token: str, body: dict | None = None
        ) -> web.StreamResponse:
            payload = Mock()
            payload.readany = AsyncMock(side_effect=[json.dumps(body).encode(), b""])
            request = make_mocked_request(
                method,
                path,
                headers={
                    "Authorization": "Bearer " + token,
                    "Content-Type": "application/json",
                    "X-Session-Proof": PROOF_A,
                },
                payload=payload,
            )
            return await application._handle(request)

        denied = await send("POST", "/v1/sessions", token="bad", body=OPEN_A)
        assert denied.status == 401
        assert json.loads(denied.body) == {"version": "v1", "error": "unauthorized"}
        assert not trace.root.exists()
        assert (
            await send("POST", "/v1/sessions", token=TOKEN, body=OPEN_A)
        ).status == 201
        close = f"/v1/sessions/{SESSION_A}"
        assert (await send("DELETE", close, token=TOKEN)).status == 200
        assert (await send("DELETE", close, token=TOKEN)).status == 200
        entries = _read_trace(trace, SESSION_A)
        assert [(row["operation"], row["outcome"]) for row in entries] == [
            ("session_open", "started"),
            ("session_open", "success"),
            ("session_close", "started"),
            ("session_close", "success"),
        ]
        assert all(
            row["run_id"] is None and row["trace_id"] == SESSION_A for row in entries
        )
        assert TOKEN not in (trace.root / f"{SESSION_A}.jsonl").read_text()
        assert PROOF_A not in (trace.root / f"{SESSION_A}.jsonl").read_text()

    asyncio.run(scenario())


def test_session_trace_reserve_is_required_before_external_admission(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        dependencies = Dependencies(tmp_path)
        application = app(dependencies, limit=135_000)
        application.freeze()
        payload = Mock()
        payload.readany = AsyncMock(side_effect=[json.dumps(OPEN_A).encode(), b""])
        request = make_mocked_request(
            "POST",
            "/v1/sessions",
            headers={
                "Authorization": "Bearer " + TOKEN,
                "Content-Type": "application/json",
                "X-Session-Proof": PROOF_A,
            },
            payload=payload,
        )
        response = await application._handle(request)
        assert response.status == 507
        assert json.loads(response.body)["error"] == "storage_budget_exceeded"
        assert ("POST", "/v1/environments/admit") not in dependencies.calls
        assert not list(tmp_path.glob("*.reserve"))
        assert not list((tmp_path / ".mounted-sessions").glob("*.json"))

    asyncio.run(scenario())

"""Контракты отвергают опасные входы и ложные успешные итоги."""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from contracts import ContractError
from contracts.mounted import validate_mounted
from contracts.validation import _validate_tokens, validate_task_id


def test_v1_gateway_status_and_reconnect_payloads() -> None:
    session_id, run_id = "1" * 32, "2" * 32
    status = {
        "version": "v1",
        "session_id": session_id,
        "run_id": run_id,
        "task_id": None,
        "state": "running",
        "result": None,
    }
    validate_mounted(
        "session_status",
        {"version": "v1", "session_id": session_id, "state": "pending_mount"},
    )
    validate_mounted("session_mount", {})
    validate_mounted("event_cursor", 0)
    validate_mounted("run_status", status)
    history = {
        "error": "history_unavailable",
        "earliest_seq": 8,
        "run_status": status,
    }
    validate_mounted("history_unavailable", history)
    with pytest.raises(ContractError):
        validate_mounted("history_unavailable", {**history, "earliest_seq": 0})

    with pytest.raises(ContractError):
        validate_mounted("run_status", {**status, "state": "terminal"})
    terminal = {
        "version": "v1",
        "session_id": session_id,
        "run_id": run_id,
        "execution_status": "timeout",
        "collection_status": "incomplete",
        "writers_stopped": True,
        "evidence_status": "not_required",
        "errors": [{"stage": "execution", "code": "timeout"}],
        "tokens": {},
        "provenance": {},
    }
    validate_mounted("run_status", {**status, "state": "terminal", "result": terminal})
    validate_mounted("event", {"seq": 8, "type": "result", "result": terminal})


def test_v1_gateway_tunnel_and_error_have_route_version() -> None:
    key = "ssh-ed25519 " + "A" * 68
    registration = {
        "ssh_port": 2222,
        "export_client_key": key,
    }
    validate_mounted("session_tunnel_status", registration)
    validate_mounted("session_tunnel", {"export_host_public_key": key})
    with pytest.raises(ContractError):
        validate_mounted("session_tunnel_status", {**registration, "ssh_port": 0})

    error = {"error": "invalid_request"}
    validate_mounted("gateway_error", error)
    validate_mounted("gateway_error", {**error, "version": "v1"})
    with pytest.raises(ContractError):
        validate_mounted("gateway_error", {**error, "version": "v0"})


@pytest.mark.parametrize(
    ("method", "params", "invalid"),
    [
        (
            "process/start",
            {
                "processId": "p1",
                "argv": ["/bin/true"],
                "cwd": "file:///work",
                "env": {},
                "tty": False,
            },
            {"argv": [False]},
        ),
        ("fs/readFile", {"path": "file:///work/input.txt"}, {"path": 0}),
        (
            "fs/writeFile",
            {"path": "file:///work/output.txt", "dataBase64": "b2s="},
            {"dataBase64": None},
        ),
    ],
)
def test_pinned_executor_request_payloads(
    method: str, params: dict, invalid: dict
) -> None:
    request = {"id": 1, "method": method, "params": params}
    validate_mounted("executor_tool_request", request)
    with pytest.raises(ContractError):
        validate_mounted(
            "executor_tool_request", {**request, "params": {**params, **invalid}}
        )


def test_pinned_executor_reply_and_process_notifications() -> None:
    validate_mounted("executor_reply", {"id": 1, "result": {"processId": "p1"}})
    error = {"code": -32602, "message": "Invalid params"}
    validate_mounted("executor_reply", {"id": 1, "error": error})
    with pytest.raises(ContractError):
        validate_mounted("executor_reply", {"id": 1, "result": {}, "error": error})
    event = {"processId": "p1", "seq": 1}
    output = {**event, "stream": "stdout", "chunk": "b2s="}
    validate_mounted(
        "executor_process_event", {"method": "process/output", "params": output}
    )
    validate_mounted(
        "executor_process_event",
        {"method": "process/exited", "params": {**event, "exitCode": 7}},
    )
    validate_mounted(
        "executor_process_event", {"method": "process/closed", "params": event}
    )
    with pytest.raises(ContractError):
        validate_mounted(
            "executor_process_event", {"method": "process/exited", "params": event}
        )


@pytest.mark.parametrize(
    "filename",
    ["common.schema.json", "mounted.schema.json", "mounted_report.schema.json"],
)
def test_current_json_schemas_are_valid(filename: str) -> None:
    path = Path(__file__).resolve().parents[1] / "contracts" / filename
    Draft202012Validator.check_schema(json.loads(path.read_text(encoding="utf-8")))


@pytest.mark.parametrize("task_id", ["B1.1", "C1", "own_search.v2-ru", "A" * 64])
def test_task_id_matches_catalog_and_run_start(task_id: str) -> None:
    validate_task_id(task_id)
    validate_mounted(
        "run_start",
        {"run_id": "a" * 32, "prompt": "Run task", "timeout_s": 1, "task_id": task_id},
    )


@pytest.mark.parametrize(
    "task_id", ["", "../C1", "B2/1", "C1\n", "C1\t", "Б1", "A" * 65, 123]
)
def test_task_id_rejects_unsafe_or_malformed_values(task_id: object) -> None:
    with pytest.raises(ContractError):
        validate_task_id(task_id)
    request = {"run_id": "a" * 32, "prompt": "Run task", "timeout_s": 1}
    with pytest.raises(ContractError):
        validate_mounted("run_start", {**request, "task_id": task_id})


def test_v1_run_start_allows_no_task_id() -> None:
    request = {"run_id": "a" * 32, "prompt": "Run task", "timeout_s": 1}
    validate_mounted("run_start", request)
    validate_mounted("run_start", {**request, "task_id": None})


def test_observed_tokens_keep_unknown_usage_distinct_from_zero() -> None:
    tokens = {
        "limit": 30_000,
        "mode": "observed_usage",
        "output_limit": 2048,
        "actual": None,
        "unknown_reason": "upstream_usage_unconfirmed",
        "reserved": 2048,
        "input": None,
        "output": None,
        "cached": None,
        "over_target": None,
    }
    _validate_tokens(tokens)
    with pytest.raises(ContractError, match="превышения"):
        _validate_tokens({**tokens, "over_target": False})
    with pytest.raises(ContractError, match="требует причины"):
        _validate_tokens({**tokens, "unknown_reason": None})
    with pytest.raises(ContractError, match="резервирует"):
        _validate_tokens({**tokens, "reserved": 2049})


def test_observed_tokens_report_overshoot() -> None:
    tokens = {
        "limit": 30_000,
        "mode": "observed_usage",
        "output_limit": 2048,
        "actual": 31_100,
        "unknown_reason": None,
        "reserved": 0,
        "input": 30_000,
        "output": 1100,
        "cached": 0,
        "over_target": True,
    }
    _validate_tokens(tokens)
    with pytest.raises(ContractError, match="превышения"):
        _validate_tokens({**tokens, "over_target": False})
    with pytest.raises(ContractError, match="токенный предел"):
        _validate_tokens({**tokens, "mode": "strict"})

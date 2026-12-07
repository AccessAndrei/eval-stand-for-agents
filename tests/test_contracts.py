"""Контракты отвергают опасные входы и ложные успешные итоги."""

import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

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
    validate_mounted("control_request", {"version": "v1"})
    validate_mounted("event_cursor", 0)
    validate_mounted("run_status", status)
    history = {
        "version": "v1",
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
        "continuation_ready": False,
        "evidence_status": "not_required",
        "errors": [{"stage": "execution", "code": "timeout"}],
        "tokens": {},
        "provenance": {},
    }
    validate_mounted("run_status", {**status, "state": "terminal", "result": terminal})
    validate_mounted(
        "event", {"version": "v1", "seq": 8, "type": "result", "result": terminal}
    )
    obsolete = {**terminal, "evidence": {"codex_version": "0.159.3"}}
    with pytest.raises(ContractError):
        validate_mounted(
            "run_status", {**status, "state": "terminal", "result": obsolete}
        )
    with pytest.raises(ContractError):
        validate_mounted(
            "event", {"version": "v1", "seq": 8, "type": "result", "result": obsolete}
        )


def test_v1_gateway_tunnel_and_error_have_message_version() -> None:
    key = "ssh-ed25519 " + "A" * 68
    registration = {
        "version": "v1",
        "ssh_port": 2222,
        "export_client_key": key,
    }
    validate_mounted("session_tunnel_status", registration)
    validate_mounted("session_tunnel", {"version": "v1", "export_host_public_key": key})
    with pytest.raises(ContractError):
        validate_mounted("session_tunnel_status", {**registration, "ssh_port": 0})

    error = {"error": "invalid_request"}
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
            "process/write",
            {"processId": "p1", "chunk": "b2s=", "writeId": "1:0"},
            {"writeId": ""},
        ),
        ("process/terminate", {"processId": "p1"}, {"processId": 1}),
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
    [
        "client-server.v1.schema.json",
        "harness-sandbox.v1.schema.json",
        "common.schema.json",
        "mounted.schema.json",
        "mounted_report.schema.json",
    ],
)
def test_current_json_schemas_are_valid(filename: str) -> None:
    path = Path(__file__).resolve().parents[1] / "contracts" / filename
    Draft202012Validator.check_schema(json.loads(path.read_text(encoding="utf-8")))


def test_v1_protocol_entrypoints_resolve_against_local_mounted_schema() -> None:
    root = Path(__file__).resolve().parents[1] / "contracts"
    mounted = json.loads((root / "mounted.schema.json").read_text(encoding="utf-8"))
    registry = Registry().with_resource(mounted["$id"], Resource.from_contents(mounted))
    client, sandbox = (
        Draft202012Validator(
            json.loads((root / filename).read_text(encoding="utf-8")), registry=registry
        )
        for filename in (
            "client-server.v1.schema.json",
            "harness-sandbox.v1.schema.json",
        )
    )
    session_open = {
        "version": "v1",
        "session_id": "a" * 32,
        "profile": "mock",
        "mode": "rw",
    }
    provision = {
        "version": "v1",
        "session_id": "a" * 32,
        "project_id": "eval-stand",
        "workspace_ref": "b" * 32,
        "mode": "rw",
    }
    environment = {
        "version": "v1",
        "session_id": "a" * 32,
        "project_id": "eval-stand",
        "handle": "d" * 48,
        "fingerprint": "e" * 64,
        "state": "ready",
        "collection_status": "not_started",
        "cleanup_status": "not_started",
        "errors": [],
    }
    assert client.is_valid(session_open)
    assert not client.is_valid({**session_open, "version": "v0"})
    assert not client.is_valid(provision)
    assert client.is_valid({"version": "v1", "error": "invalid_request"})
    assert not client.is_valid({"version": "v1", "error": "history_unavailable"})
    assert sandbox.is_valid(provision)
    assert sandbox.is_valid(environment)
    assert sandbox.is_valid({**environment, "run_id": "c" * 32})
    assert not sandbox.is_valid({**environment, "run_id": "c" * 32, "state": "unknown"})
    assert not sandbox.is_valid({**environment, "version": "v0"})
    assert not sandbox.is_valid(session_open)
    assert sandbox.is_valid({"id": 1, "result": {"processId": "p1"}})


@pytest.mark.parametrize("task_id", ["B1.1", "C1", "own_search.v2-ru", "A" * 64])
def test_task_id_matches_catalog_and_run_start(task_id: str) -> None:
    validate_task_id(task_id)
    validate_mounted(
        "run_start",
        {
            "version": "v1",
            "run_id": "a" * 32,
            "prompt": "Run task",
            "timeout_s": 1,
            "task_id": task_id,
        },
    )


@pytest.mark.parametrize(
    "task_id", ["", "../C1", "B2/1", "C1\n", "C1\t", "Б1", "A" * 65, 123]
)
def test_task_id_rejects_unsafe_or_malformed_values(task_id: object) -> None:
    with pytest.raises(ContractError):
        validate_task_id(task_id)
    request = {
        "version": "v1",
        "run_id": "a" * 32,
        "prompt": "Run task",
        "timeout_s": 1,
    }
    with pytest.raises(ContractError):
        validate_mounted("run_start", {**request, "task_id": task_id})


def test_v1_run_start_allows_no_task_id() -> None:
    request = {
        "version": "v1",
        "run_id": "a" * 32,
        "prompt": "Run task",
        "timeout_s": 1,
    }
    validate_mounted("run_start", request)
    validate_mounted("run_start", {**request, "task_id": None})


@pytest.mark.parametrize(
    ("kind", "body"),
    [
        ("session_open", {"session_id": "a" * 32, "profile": "mock", "mode": "rw"}),
        ("session_tunnel", {"export_host_public_key": "ssh-ed25519 " + "A" * 68}),
        (
            "session_tunnel_status",
            {"ssh_port": 2222, "export_client_key": "ssh-ed25519 " + "A" * 68},
        ),
        ("control_request", {}),
        ("run_start", {"run_id": "b" * 32, "prompt": "Hello", "timeout_s": 1}),
        ("event", {"seq": 1, "type": "message", "text": "Hello"}),
        ("gateway_error", {"error": "invalid_request"}),
        ("manager_admission_status", {"status": "reserved"}),
    ],
)
def test_project_protocol_messages_require_v1(kind: str, body: dict) -> None:
    validate_mounted(kind, {**body, "version": "v1"})
    with pytest.raises(ContractError):
        validate_mounted(kind, body)
    with pytest.raises(ContractError):
        validate_mounted(kind, {**body, "version": "v0"})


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

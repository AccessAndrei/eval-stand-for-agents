"""Проверка разбора сохранённых отчётов БАФ и независимых исходов v1."""

import csv
import json
import sys
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import pytest

from baf.runner.catalog import CatalogError, load_catalog_command_rules, load_dataset
from contracts import ContractError
from contracts.mounted_report import (
    course_model_status,
    validate_course_model_evidence,
    validate_mounted_report,
)
from scripts.analyze_baf import inventory, main, runs_from_report, summarize

DATASET = Path("baf/control.yaml")
B5_COMMAND_KIND = load_catalog_command_rules(DATASET.parent)["B5.1"].command_kind
STARTED = "2026-11-20T10:00:00+00:00"
FINISHED = "2026-11-20T10:01:00+00:00"
COMMIT = "01fc69f4026735edfdf6789820549727a4867b11"
IMAGE = "sha256:" + "a" * 64
MODEL_VERSION = "rated-model-2026-11-21"
COURSE_EVIDENCE = {
    "model_version": MODEL_VERSION,
    "intelligence_index": 34,
    "checked_at": STARTED,
    "comparison": "exact",
    "source": "https://artificialanalysis.ai/models/test-pair",
    "baseline_model_version": "DeepSeek V4 Flash (Max)",
    "baseline_intelligence_index": 33,
    "baseline_source": "https://artificialanalysis.ai/models/test-baseline",
}


def pending(task_id: str) -> dict:
    return {
        "task_id": task_id,
        "run_id": None,
        "session_id": None,
        "result": None,
        "started_at": None,
        "finished_at": None,
        "duration_s": None,
        "files_status": "not_run",
        "evidence_status": "not_run",
        "cleanup_status": "not_run",
        "cleanup": None,
        "checker_status": "not_run",
        "checker_reason": None,
        "skip_reason": "Запуск остановлен: cleanup_failed",
        "trace_path": None,
        "artifact_path": None,
        "errors": [],
    }


def attempt(task_id: str, ordinal: int, *, cleanup_failed: bool) -> dict:
    run_id = f"{ordinal:032x}"
    session_id = f"{ordinal + 10:032x}"
    status = "failed" if cleanup_failed else "success"
    return {
        **pending(task_id),
        "run_id": run_id,
        "session_id": session_id,
        "started_at": STARTED,
        "finished_at": FINISHED,
        "duration_s": 19.5,
        "files_status": "confirmed",
        "evidence_status": "not_required",
        "cleanup_status": status,
        "cleanup": {
            "server_status": status,
            "export_drained": True,
            "tunnel_closed": True,
            "error": "cleanup_unconfirmed" if cleanup_failed else None,
        },
        "checker_status": "passed" if cleanup_failed else "failed",
        "checker_reason": "Ответ верен" if cleanup_failed else "Неверное значение",
        "skip_reason": None,
        "trace_path": f"{run_id}/trace.json",
        "artifact_path": f"{run_id}/work",
        "errors": [
            {"stage": "cleanup", "code": "cleanup_failed", "message": "Ошибка очистки"}
        ]
        if cleanup_failed
        else [],
        "result": {
            "version": "v1",
            "task_id": task_id,
            "run_id": run_id,
            "session_id": session_id,
            "trace_id": run_id,
            "provider_profile": "mock",
            "model": "mock-codex",
            "provider_snapshot": {
                "name": "mock",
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
            "execution_status": "success",
            "collection_status": "complete",
            "writers_stopped": True,
            "continuation_ready": not cleanup_failed,
            "evidence_status": "not_required",
            "evidence": None,
            "errors": [],
            "tokens": {
                "limit": 30000,
                "mode": "strict",
                "output_limit": 1024,
                "over_target": None if cleanup_failed else False,
                "reserved": 0,
                "actual": None if cleanup_failed else 73,
                "input": None if cleanup_failed else 48,
                "output": None if cleanup_failed else 25,
                "cached": None if cleanup_failed else 0,
                "unknown_reason": "usage_unavailable" if cleanup_failed else None,
            },
            "provenance": {
                "codex_version": "0.159.3",
                "commit": COMMIT,
                "image_digest": IMAGE,
                "architecture": "arm64",
                "origin": "source_build",
            },
            "started_at": STARTED,
            "finished_at": FINISHED,
            "duration_s": 7.0,
            "last_seq": 3,
        },
    }


@pytest.fixture
def report() -> dict:
    tasks = load_dataset(DATASET)
    return {
        "version": "v1",
        "batch_id": "f" * 32,
        "provider_profile": "mock",
        "started_at": STARTED,
        "finished_at": FINISHED,
        "tasks": [
            attempt(tasks[0].id, 1, cleanup_failed=False),
            attempt(tasks[1].id, 2, cleanup_failed=True),
            *(pending(task.id) for task in tasks[2:]),
        ],
        "evaluated": 2,
        "wrong_answers": 1,
        "technical_skips": 3,
        "success": False,
        "course_model_status": {
            "status": "unconfirmed",
            "model_version": None,
            "intelligence_index": None,
            "checked_at": None,
            "reason": "Нет подтверждения допуска",
        },
    }


def test_siwc_report_preserves_the_configured_limit(report: dict) -> None:
    report["provider_profile"] = "chatgpt_plan"
    results = [row["result"] for row in report["tasks"] if row["result"] is not None]
    for result in results:
        result["provider_profile"] = "chatgpt_plan"
        result["provider_snapshot"].update(
            name="chatgpt_plan",
            endpoint="https://api.openai.com/v1",
            auth="siwc",
            budget_mode="observed_usage",
            budget_mechanism="observed-usage-v1",
            output_limit=None,
            token_limit=50_000,
        )
        result["tokens"].update(limit=50_000, mode="observed_usage", output_limit=None)
    validate_mounted_report(report)

    results[0]["tokens"]["limit"] = 30_000
    with pytest.raises(ContractError, match="Токенный предел не соответствует"):
        validate_mounted_report(report)


def test_inventory_preserves_canonical_and_execution_prompts() -> None:
    canonical, dataset_only, *_ = load_dataset(DATASET)
    execution = replace(canonical, messages=("Формулировка запуска",))

    canonical_row, extra_row = inventory((canonical,), (execution, dataset_only))

    assert canonical_row["prompt"] == "\n".join(canonical.messages)
    assert canonical_row["execution_prompt"] == execution.messages[0]
    assert extra_row["prompt"] == extra_row["execution_prompt"]


@pytest.mark.parametrize("with_continuation", [False, True])
def test_v1_analyzer_preserves_result_and_counters_in_eda(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    report: dict,
    with_continuation: bool,
) -> None:
    if with_continuation:
        report["tasks"][0]["result"].update(
            harness_released=True,
            native_continuation_safe=True,
            proxy_closed=True,
            continuation_ready=True,
        )
    report_file = tmp_path / "report.json"
    report_file.write_text(json.dumps(report), encoding="utf-8")
    output = tmp_path / "eda"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "analyze_baf",
            "--dataset",
            str(DATASET),
            "--report",
            str(report_file),
            "--output",
            str(output),
        ],
    )
    main()
    with (output / "runs.csv").open(encoding="utf-8") as source:
        rows = list(csv.DictReader(source))
    assert [row["task_id"] for row in rows] == [
        row["task_id"] for row in report["tasks"]
    ]
    assert rows[0]["checker_reason"] == "Неверное значение"
    assert rows[0]["tokens_total"] == "73" and rows[0]["tokens_cached"] == "0"
    assert rows[0]["duration_s"] == "7.0" and rows[0]["attempt_duration_s"] == "19.5"
    assert rows[0]["source_commit"] == COMMIT and rows[0]["image_digest"] == IMAGE
    assert rows[0]["trace_path"] == report["tasks"][0]["trace_path"]
    assert (
        rows[1]["execution_status"] == "success"
        and rows[1]["checker_status"] == "passed"
    )
    assert (
        rows[1]["files_status"] == "confirmed" and rows[1]["cleanup_status"] == "failed"
    )
    assert (
        rows[1]["tokens_total"] == ""
        and rows[1]["tokens_unknown_reason"] == "usage_unavailable"
    )
    assert (
        rows[2]["session_id"] == ""
        and rows[2]["skip_reason"] == "Запуск остановлен: cleanup_failed"
    )
    with (output / "task_inventory.csv").open(encoding="utf-8") as source:
        inventory_rows = {row["task_id"]: row for row in csv.DictReader(source)}
    assert "B1.2" not in {row["task_id"] for row in rows}
    assert inventory_rows["B1.2"]["ready"] == "True"
    summary = json.loads((output / "summary.json").read_text(encoding="utf-8"))
    assert summary["ready"]["tasks"] == summary["specification"]["tasks"]
    assert summary["ready"]["description_only_ids"] == []
    assert {
        field: summary["results"][field]
        for field in ("evaluated", "wrong_answers", "technical_skips", "success")
    } == {"evaluated": 2, "wrong_answers": 1, "technical_skips": 3, "success": False}


def test_v1_source_hashes_include_checker_inputs_and_grader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, report: dict
) -> None:
    dataset = Path("baf/catalog.yaml")
    tasks = load_dataset(dataset)
    report.update(
        tasks=[pending(task.id) for task in tasks],
        evaluated=0,
        wrong_answers=0,
        technical_skips=len(tasks),
    )
    report_path = tmp_path / "report.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "analyze_baf",
            "--dataset",
            str(dataset),
            "--report",
            str(report_path),
            "--output",
            str(tmp_path),
        ],
    )
    main()
    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    sources = {source["path"]: source["sha256"] for source in summary["sources"]}
    for path in (
        "baf/B3-create/B3.2-sorted-csv/expected.yaml",
        "baf/B4-edit/B4.2-rename-total/edits.yaml",
        "baf/runner/python_grader.py",
    ):
        assert sources[path] == sha256(Path(path).read_bytes()).hexdigest()


@pytest.mark.parametrize(
    "fault",
    [
        "counter",
        "order",
        "identity",
        "provenance",
        "tokens",
        "writers",
        "continuation",
        "cleanup",
        "execution",
        "model",
        "not_started",
        "version",
    ],
)
def test_v1_analyzer_rejects_inconsistent_report(report: dict, fault: str) -> None:
    row = report["tasks"][0]
    result = row["result"]
    if fault == "counter":
        report["technical_skips"] = 0
    elif fault == "order":
        report["tasks"][0], report["tasks"][1] = report["tasks"][1], report["tasks"][0]
    elif fault == "identity":
        result["session_id"] = "c" * 32
    elif fault == "provenance":
        result["provenance"]["image_digest"] = None
    elif fault == "tokens":
        result["tokens"]["actual"] = 72
    elif fault == "writers":
        result["writers_stopped"] = False
    elif fault == "continuation":
        result["continuation_ready"] = "true"
    elif fault == "cleanup":
        row["cleanup_status"] = "failed"
    elif fault == "execution":
        result["execution_status"] = "transport_error"
    elif fault == "model":
        result.update(model=None, provider_snapshot=None)
    elif fault == "not_started":
        report["tasks"][-1]["evidence_status"] = "complete"
    else:
        report["version"] = "v2"
    with pytest.raises(ValueError):
        runs_from_report(report, load_dataset(DATASET))


def test_v1_requires_evidence_to_accept_b5_checker_verdict(report: dict) -> None:
    task = load_dataset(DATASET)[-1]
    report.update(
        tasks=[attempt("B5.1", 5, cleanup_failed=True)],
        evaluated=1,
        wrong_answers=0,
        technical_skips=0,
    )
    with pytest.raises(ContractError, match="полного доказательства"):
        runs_from_report(report, (task,))


def test_v1_rejects_attempt_after_cleanup_failure(report: dict) -> None:
    tasks = load_dataset(DATASET)
    report["tasks"][2] = attempt(tasks[2].id, 3, cleanup_failed=False)
    report.update(evaluated=3, wrong_answers=2, technical_skips=2)
    with pytest.raises(ContractError, match="после ошибки очистки"):
        runs_from_report(report, tasks)


@pytest.mark.parametrize("successful_command", [True, False])
@pytest.mark.parametrize("harness_attested", [False, True])
def test_v1_requires_successful_command_for_passing_b5_verdict(
    report: dict, successful_command: bool, harness_attested: bool
) -> None:
    task = load_dataset(DATASET)[-1]
    row = attempt(task.id, 5, cleanup_failed=True)
    result = row["result"]
    item = {
        "type": "commandExecution",
        "command_kind": B5_COMMAND_KIND,
        "thread_id": "thread-1",
        "turn_id": "turn-1",
        "item_id": "item-1",
        "source": "agent",
    }
    result["evidence_status"] = row["evidence_status"] = "complete"
    result["evidence"] = {
        "version": "v1",
        "run_id": row["run_id"],
        "session_id": row["session_id"],
        "codex_version": "0.159.3",
        "thread_id": "thread-1",
        "turn_id": "turn-1",
        "events": [
            {**item, "phase": "started"},
            {**item, "phase": "completed", "exit_code": 0},
        ]
        if successful_command
        else [],
    }
    if harness_attested:
        result["harness_provenance"] = {
            "name": "codex",
            "version": "0.159.3",
            "commit": "b" * 40,
        }
        del result["evidence"]["codex_version"]
    report.update(tasks=[row], evaluated=1, wrong_answers=0, technical_skips=0)
    if successful_command:
        assert runs_from_report(report, (task,))[0]["checker_status"] == "passed"
    else:
        with pytest.raises(ContractError, match="расходится с доказательством"):
            runs_from_report(report, (task,))
        row["checker_status"] = "failed"
        report["wrong_answers"] = 1
        assert runs_from_report(report, (task,))[0]["checker_status"] == "failed"


def test_current_analyzer_rejects_v0_report(report: dict) -> None:
    report["version"] = "v0"
    with pytest.raises(ContractError, match="схемы отчёта v1"):
        runs_from_report(report, load_dataset(DATASET))


def test_current_analyzer_rejects_historical_catalog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, report: dict
) -> None:
    report_path = tmp_path / "report.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    catalog = tmp_path / "catalog.yaml"
    catalog.write_text("bafs: {}\ncomposite: []\n", encoding="utf-8")
    output = tmp_path / "eda"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "analyze_baf",
            "--catalog",
            str(catalog),
            "--dataset",
            str(DATASET),
            "--report",
            str(report_path),
            "--output",
            str(output),
        ],
    )
    with pytest.raises(CatalogError, match="Неподдерживаемая версия манифеста"):
        main()
    assert not output.exists()


def test_smoke_analysis_has_smoke_verdicts_only(report: dict) -> None:
    tasks = load_dataset(DATASET)
    report.update(mode="smoke", evaluated=0, wrong_answers=0, technical_skips=4)
    for row, status in zip(
        report["tasks"], ("passed", "technical_skip", *["not_run"] * 3), strict=True
    ):
        row.update(smoke_status=status, checker_status="not_run", checker_reason=None)
    report["tasks"][1]["skip_reason"] = "Ошибка очистки"

    rows = runs_from_report(report, tasks)
    summary = summarize([], rows)["results"]
    assert summary["smoke_statuses"] == {"passed": 1, "technical_skip": 1, "not_run": 3}
    assert "checker_statuses" not in summary and "checker_status" not in rows[0]

    report["tasks"][1].update(smoke_status="passed", skip_reason=None)
    with pytest.raises(ContractError, match="подтверждения файлов и очистки"):
        runs_from_report(report, tasks)


@pytest.mark.parametrize(
    ("comparison", "index", "observed_model", "expected"),
    [
        ("exact", 34, MODEL_VERSION, "confirmed"),
        ("exact", 34, "different-model-2026-11-21", "unconfirmed"),
        ("model_upper_bound", 28, MODEL_VERSION, "unconfirmed"),
        ("model_upper_bound", 34, MODEL_VERSION, "unconfirmed"),
    ],
)
def test_course_eligibility_uses_observed_version_and_comparable_rating(
    report: dict, comparison: str, index: int, observed_model: str, expected: str
) -> None:
    task = load_dataset(DATASET)[0]
    attempt_row = report["tasks"][0]
    result = attempt_row["result"]
    result.update(model="requested-model-alias", observed_model=observed_model)
    result["provider_snapshot"].update(
        model="requested-model-alias", auth="api_key", api_key_env="MODEL_API_KEY"
    )
    declared = {
        **COURSE_EVIDENCE,
        "intelligence_index": index,
        "comparison": comparison,
    }
    validate_course_model_evidence(declared)
    status = course_model_status([attempt_row], declared)
    assert status["status"] == expected
    report.update(
        tasks=[attempt_row], technical_skips=0, evaluated=1, course_model_status=status
    )
    [analyzed] = runs_from_report(report, (task,))
    assert analyzed["model"] == "requested-model-alias"
    assert analyzed["observed_model"] == observed_model
    # Неверный ответ не отменяет проверку допуска, но подделанный статус отклоняется.
    assert analyzed["checker_status"] == "failed"
    status["status"] = "unconfirmed" if expected == "confirmed" else "confirmed"
    status["reason"] = "Неподтверждённый источник" if expected == "confirmed" else None
    with pytest.raises(ContractError, match="Статус допуска модели"):
        runs_from_report(report, (task,))


@pytest.mark.parametrize("observed_in_failed_attempt", [False, True])
def test_course_eligibility_requires_version_and_usage_in_same_live_attempt(
    observed_in_failed_attempt: bool,
) -> None:
    live = attempt("B1.1", 1, cleanup_failed=False)
    live["result"].update(model=MODEL_VERSION)
    live["result"]["provider_snapshot"].update(
        model=MODEL_VERSION, auth="api_key", api_key_env="MODEL_API_KEY"
    )
    rows = [live]
    if observed_in_failed_attempt:
        failed = attempt("B2.1", 2, cleanup_failed=False)
        failed["result"].update(
            model=MODEL_VERSION,
            observed_model=MODEL_VERSION,
            execution_status="provider_error",
        )
        failed["result"]["provider_snapshot"].update(
            model=MODEL_VERSION, auth="api_key", api_key_env="MODEL_API_KEY"
        )
        rows.append(failed)

    status = course_model_status(rows, COURSE_EVIDENCE)
    assert status["status"] == "unconfirmed"
    assert status["model_version"] == MODEL_VERSION
    status = course_model_status(
        rows,
        {
            **COURSE_EVIDENCE,
            "comparison": "model_upper_bound",
            "intelligence_index": 28,
        },
    )
    assert status["status"] == "unconfirmed"
    assert "ниже" in status["reason"] and status["intelligence_index"] == 28

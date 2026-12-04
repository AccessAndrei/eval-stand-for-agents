"""Офлайн-проверки полной кампании БАФ и возобновления на границе отчёта."""

import json
import sys
from pathlib import Path

import pytest

from baf.runner import campaign
from baf.runner.catalog import Task
from contracts.mounted_report import course_model_status, quality_totals
from services.common.storage import atomic_json

HISTORY = Path("results/checkpoint-2")
HARNESS_COMMIT = "01fc69f4026735edfdf6789820549727a4867b11"
CLIENT_COMMIT = "a" * 40


def read(path: Path) -> dict:
    return json.loads(path.read_bytes())


def pair(name: str, *, live: bool) -> dict:
    evidence = read(HISTORY / "luna-aa.json")
    config = {
        "id": name,
        "profile": "api",
        "harness_commit": HARNESS_COMMIT,
        "model_evidence": evidence,
    }
    if live:
        evidence.update(model_version=f"test-model-{name}", intelligence_index=40)
        evidence["comparison"] = "exact"
        port = 8080 if name == "alpha" else 8081
        config["gateway"] = f"http://127.0.0.1:{port}"
    return config


def environment() -> dict:
    return {
        "server_commit": CLIENT_COMMIT,
        "sandbox_image_id": "sha256:" + "1" * 64,
        "harness_image_id": "sha256:" + "2" * 64,
        "mount_type": "fuse.sshfs",
        "mount_version": "3.7.3",
        "limits": {
            "nano_cpus": 120_000_000,
            "memory_bytes": 320_000_000,
            "pids": 64,
            "tmpfs_bytes": 8_000_000,
            "workspace_write_bytes": 1_000_000,
        },
    }


def invoke(monkeypatch: pytest.MonkeyPatch, *args: str | Path) -> int:
    monkeypatch.setattr(sys, "argv", ["campaign", *map(str, args)])
    return campaign.main()


def test_import_historical_resume_and_reject_duplicate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "aggregate"
    atomic_json(plan, {"pairs": [pair("luna", live=False)]})
    args = ("aggregate", output)
    first = (
        "--report",
        f"luna/1/course={HISTORY / 'course/report.json'}",
        "--report",
        f"luna/1/own={HISTORY / 'own/report.json'}",
    )
    remaining = ("--report", f"luna/1/own={HISTORY / 'own-remaining/report.json'}")
    assert invoke(monkeypatch, *args, "--plan", plan, "--repeats", "1", *first) == 0
    [partial] = read(output / "summary.json")["pairs"]
    assert partial["metrics"]["not_started"] == 8
    manifest = (output / "manifest.json").read_bytes()
    assert invoke(monkeypatch, *args, *remaining) == 0
    summary = read(output / "summary.json")
    assert summary["countable_pairs"] == 0
    [result] = summary["pairs"]
    metrics = result["metrics"]
    assert result["model_status"] == "unconfirmed"
    assert (metrics["planned"], metrics["passed"], metrics["failed"]) == (39, 35, 3)
    assert metrics["technical"] == metrics["unknown_usage"] == 1
    assert metrics["not_started"] == metrics["missing"] == 0
    assert metrics["tokens"]["sum"] == 392575
    assert metrics["duration_s"]["stddev"] > 0
    assert {row["task_id"]: row["verdict"] for row in result["basis"]} == {
        "C1": "inconclusive",
        "C2": "supported",
        "C3": "inconclusive",
        "C4": "counterexample",
    }
    assert manifest == (output / "manifest.json").read_bytes()
    assert invoke(monkeypatch, *args) == 0
    assert read(output / "summary.json") == summary
    assert invoke(monkeypatch, *args, *remaining) == 2
    assert read(output / "summary.json") == summary


def test_import_rejects_mismatched_tasks_and_mutated_raw_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output, report = (
        tmp_path / "plan.json",
        tmp_path / "aggregate",
        tmp_path / "short.json",
    )
    atomic_json(plan, {"pairs": [pair("luna", live=False)]})
    report.write_bytes((HISTORY / "short/report.json").read_bytes())
    args = ("aggregate", output)
    assert (
        invoke(monkeypatch, *args, "--plan", plan, "--report", f"luna/1/own={report}")
        == 2
    )
    assert invoke(monkeypatch, *args, "--report", f"luna/1/course={report}") == 0
    state = (output / "reports.json").read_bytes()
    report.write_bytes(report.read_bytes() + b"\n")
    assert invoke(monkeypatch, *args) == 2
    assert (output / "reports.json").read_bytes() == state


@pytest.mark.parametrize(
    ("execution_status", "error_code", "checker_status", "outcome"),
    [
        ("timeout", "timeout", "failed", "failed"),
        ("budget_exceeded", "budget_exceeded", "passed", "passed"),
        ("command_error", "command_error", "passed", "passed"),
        ("timeout", "transport_error", "passed", "technical"),
    ],
)
def test_campaign_preserves_evaluated_attempts_without_infrastructure_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    execution_status: str,
    error_code: str,
    checker_status: str,
    outcome: str,
) -> None:
    plan, output, report_path = (
        tmp_path / "plan.json",
        tmp_path / "out",
        tmp_path / "short.json",
    )
    atomic_json(plan, {"pairs": [pair("luna", live=False)]})
    report = read(HISTORY / "short/report.json")
    [task] = report["tasks"]
    task["checker_status"] = checker_status
    task["result"]["execution_status"] = execution_status
    task["result"]["errors"] = [
        {"stage": "execution", "code": error_code, "message": "Исход выполнения"}
    ]
    report.update(quality_totals(report["tasks"]))
    atomic_json(report_path, report)

    assert (
        invoke(
            monkeypatch,
            "aggregate",
            output,
            "--plan",
            plan,
            "--report",
            f"luna/1/course={report_path}",
        )
        == 0
    )
    [result] = read(output / "summary.json")["pairs"]
    assert result["metrics"][outcome] == 1
    assert result["attempts"][0]["checker_status"] == checker_status


def test_live_rejects_unconfirmed_model_before_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    first["model_evidence"]["intelligence_index"] = 28
    atomic_json(plan, {"pairs": [first, second]})
    assert invoke(monkeypatch, "run", plan, output) == 2
    assert not output.exists()


def fake_report(
    sequence: int, tasks: tuple[Task, ...], evidence: dict, *, failure: str = ""
) -> dict:
    original = read(HISTORY / "short/report.json")
    [base] = original["tasks"]
    actual_rows = []
    for index, task in enumerate(tasks):
        row = json.loads(json.dumps(base))
        uid = f"{100 * sequence + index:032x}"
        row.update(
            task_id=task.id,
            run_id=uid,
            session_id=f"{5000 + 100 * sequence + index:032x}",
            trace_path=f"{uid}/trace.json",
            artifact_path=f"{uid}/work",
        )
        result = row["result"]
        result.update(
            task_id=task.id,
            run_id=row["run_id"],
            session_id=row["session_id"],
            trace_id=uid,
            model=evidence["model_version"],
            observed_model=evidence["model_version"],
            evidence=None,
        )
        result["provider_snapshot"]["model"] = evidence["model_version"]
        if failure == "execution" and index == 1:
            row["checker_status"] = "not_run_execution_failed"
            row["checker_reason"] = None
            row["skip_reason"] = "Провайдер недоступен"
            result["execution_status"] = "provider_error"
        if failure == "cleanup" and index == 1:
            row["cleanup_status"] = "failed"
            row["cleanup"].update(server_status="failed", error="cleanup_unconfirmed")
        actual_rows.append(row)
    original.update(
        batch_id=f"{sequence:032x}",
        tasks=actual_rows,
        course_model_status=course_model_status(actual_rows, evidence),
        **quality_totals(actual_rows),
    )
    return original


@pytest.mark.parametrize("crash_after_report", [False, True])
@pytest.mark.parametrize("failure", ["execution", "cleanup"])
def test_live_preserves_terminal_report_and_runs_only_missing_slots(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    crash_after_report: bool,
    failure: str,
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    atomic_json(plan, {"pairs": [pair("alpha", live=True), pair("beta", live=True)]})
    monkeypatch.setattr(campaign, "_source", lambda: {"commit": "test"})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    datasets = campaign._dataset_tasks("course")
    monkeypatch.setattr(
        campaign, "_dataset_tasks", lambda _scope: {"course": datasets["course"][:2]}
    )
    calls: list[Path] = []

    async def run(
        _client, *, results, tasks, model_evidence, **_kwargs
    ) -> tuple[Path, dict]:
        calls.append(results)
        report = fake_report(
            len(calls),
            tasks,
            model_evidence,
            failure=failure if len(calls) == 1 else "",
        )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        if len(calls) == 1 and crash_after_report:
            raise OSError("Сбой после сохранения отчёта v1")
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output, "--scope", "course")
    assert invoke(monkeypatch, *args) == (2 if crash_after_report else 1)
    if crash_after_report:
        assert invoke(monkeypatch, *args) == 1
    assert len(calls) == 1
    assert invoke(monkeypatch, *args) == 1
    assert len(calls) == len(set(calls)) == 6
    summary = read(output / "summary.json")
    assert summary["repeats"] == 3
    assert summary["registered_slots"] == summary["planned_slots"] == 6
    alpha, beta = summary["pairs"]
    assert alpha["model_status"] == "confirmed"
    assert alpha["metrics"]["passed"] == 5
    assert alpha["metrics"]["technical"] == 1
    assert beta["metrics"]["passed"] == 6
    assert invoke(monkeypatch, *args) == 1
    assert len(calls) == 6


@pytest.mark.parametrize("attestation", ["missing", "different", "same"])
def test_full_campaign_only_counts_pairs_on_matching_attested_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, attestation: str
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    if attestation != "missing":
        first["environment"], second["environment"] = environment(), environment()
    if attestation == "different":
        second["environment"]["sandbox_image_id"] = "sha256:" + "3" * 64
    atomic_json(plan, {"pairs": [first, second]})
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    calls: list[Path] = []

    async def run(
        _client, *, results, tasks, model_evidence, **_kwargs
    ) -> tuple[Path, dict]:
        calls.append(results)
        report = fake_report(len(calls), tasks, model_evidence)
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    if attestation == "different":
        assert invoke(monkeypatch, "run", plan, output) == 2
        assert not calls
        return
    assert invoke(monkeypatch, "run", plan, output) == 0
    summary = read(output / "summary.json")
    assert len(calls) == summary["registered_slots"] == 12
    assert summary["complete_model_qualified_pairs"] == 2
    assert summary["countable_pairs"] == (2 if attestation == "same" else 0)
    assert {pair["metrics"]["passed"] for pair in summary["pairs"]} == {117}
    assert summary["environment"]["verification"] == (
        "operator_attested" if attestation == "same" else "unconfirmed"
    )


def test_source_drift_preserves_raw_report_and_blocks_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    atomic_json(plan, {"pairs": [pair("alpha", live=True), pair("beta", live=True)]})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    source = {"client_commit": CLIENT_COMMIT, "client_source_sha256": "before"}
    monkeypatch.setattr(campaign, "_source", lambda: source.copy())
    paths: list[Path] = []

    async def run(
        _client, *, results, tasks, model_evidence, **_kwargs
    ) -> tuple[Path, dict]:
        report = fake_report(1, tasks, model_evidence)
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        paths.append(path)
        source["client_source_sha256"] = "after"
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output, "--scope", "course")
    assert invoke(monkeypatch, *args) == 2
    [original] = paths
    raw = original.read_bytes()
    assert not read(output / "reports.json")["reports"]
    source["client_source_sha256"] = "before"
    assert invoke(monkeypatch, *args) == 2
    assert paths == [original]
    assert original.read_bytes() == raw

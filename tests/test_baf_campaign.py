"""Офлайн-проверки полной кампании БАФ и возобновления на границе отчёта."""

import asyncio
import json
import shutil
import sys
from collections.abc import Iterable
from pathlib import Path

import pytest

from baf.runner import __main__ as mounted_cli
from baf.runner import campaign, campaign_results
from baf.runner.catalog import Task
from baf.runner.mounted_batch import _row
from client.session import MountedClient
from contracts.mounted_report import course_model_status, quality_totals
from services.common.storage import atomic_json

HARNESS_COMMIT = "01fc69f4026735edfdf6789820549727a4867b11"
CLIENT_COMMIT = "a" * 40
STARTED = "2026-01-01T10:00:00+00:00"
FINISHED = "2026-01-01T10:00:01+00:00"


@pytest.fixture(autouse=True)
def isolate_host_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mounted_cli, "LOCAL_ENV", tmp_path / ".env")


def read(path: Path) -> dict:
    return json.loads(path.read_bytes())


def pair(name: str, *, live: bool) -> dict:
    config = {
        "id": name,
        "profile": "api",
        "harness_commit": HARNESS_COMMIT,
        "model_evidence": {
            "model_version": f"test-model-{name}",
            "intelligence_index": 40,
            "checked_at": STARTED,
            "source": "https://artificialanalysis.ai/models/test-model",
            "comparison": "exact",
            "baseline_model_version": "DeepSeek Test Flash",
            "baseline_intelligence_index": 33,
            "baseline_source": "https://artificialanalysis.ai/models/test-baseline",
        },
    }
    if live:
        config["harness"] = "codex"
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


def test_campaign_accepts_configured_dataset_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = campaign.ROOT / "baf"
    dataset_root = tmp_path / "baf"
    directory = "B1-read/B1.1-service-port"
    shutil.copytree(source / directory, dataset_root / directory)
    (dataset_root / "fixture.yaml").write_text(
        f"version: 0\ntasks:\n  - id: B1.1\n    directory: {directory}\n"
    )
    index = dataset_root / "datasets.yaml"
    index.write_text("z: fixture.yaml\nreporting: fixture.yaml\na: fixture.yaml\n")
    monkeypatch.setattr(campaign, "ROOT", tmp_path)
    assert tuple(campaign._dataset_tasks("all")) == ("a", "reporting", "z")

    config = pair("baseline", live=False)
    plan, output, report = (tmp_path / name for name in ("plan", "output", "report"))
    atomic_json(plan, {"pairs": [config]})
    assert invoke(monkeypatch, "aggregate", output, "--plan", plan, "--scope", "") == 2
    assert not output.exists()
    atomic_json(report, fake_report(1, ("B1.1",), config["model_evidence"]))
    assert (
        invoke(
            monkeypatch,
            "aggregate",
            output,
            "--plan",
            plan,
            "--scope",
            "reporting",
            "--repeats",
            "1",
            "--report",
            f"baseline/1/reporting={report}",
        )
        == 0
    )
    assert list(read(output / "manifest.json")["datasets"]) == ["reporting"]
    [result] = read(output / "summary.json")["pairs"]
    assert result["metrics"]["planned"] == result["metrics"]["passed"] == 1
    index.unlink()
    assert invoke(monkeypatch, "aggregate", output) == 0


def test_import_resume_and_reject_duplicate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "aggregate"
    config = pair("alpha", live=False)
    atomic_json(plan, {"pairs": [config]})
    tasks = campaign._dataset_tasks("course")["course"][:2]
    monkeypatch.setattr(campaign, "_dataset_tasks", lambda _scope: {"course": tasks})
    partial_report = fake_report(
        1, (task.id for task in tasks), config["model_evidence"]
    )
    pending = partial_report["tasks"][1]
    pending.update(
        artifact_path=None,
        checker_reason=None,
        checker_status="not_run",
        cleanup=None,
        cleanup_status="not_run",
        duration_s=None,
        evidence_status="not_run",
        files_status="not_run",
        finished_at=None,
        result=None,
        run_id=None,
        session_id=None,
        skip_reason="Запуск остановлен: provider_error",
        started_at=None,
        trace_path=None,
    )
    partial_report.update(quality_totals(partial_report["tasks"]))
    first_report = tmp_path / "first.json"
    remaining_report = tmp_path / "remaining.json"
    atomic_json(first_report, partial_report)
    atomic_json(
        remaining_report, fake_report(2, (tasks[1].id,), config["model_evidence"])
    )
    args = ("aggregate", output)
    first = ("--report", f"alpha/1/course={first_report}")
    remaining = ("--report", f"alpha/1/course={remaining_report}")
    assert (
        invoke(
            monkeypatch,
            *args,
            "--plan",
            plan,
            "--scope",
            "course",
            "--repeats",
            "1",
            *first,
        )
        == 0
    )
    [partial] = read(output / "summary.json")["pairs"]
    assert partial["metrics"]["not_started"] == 1
    manifest = (output / "manifest.json").read_bytes()
    assert invoke(monkeypatch, *args, *remaining) == 0
    summary = read(output / "summary.json")
    [result] = summary["pairs"]
    metrics = result["metrics"]
    assert (metrics["planned"], metrics["passed"], metrics["failed"]) == (2, 2, 0)
    assert metrics["technical"] == metrics["unknown_usage"] == 0
    assert metrics["not_started"] == metrics["missing"] == 0
    assert metrics["tokens"]["sum"] == 84
    assert manifest == (output / "manifest.json").read_bytes()
    assert invoke(monkeypatch, *args) == 0
    assert read(output / "summary.json") == summary
    assert invoke(monkeypatch, *args, *remaining) == 2
    assert read(output / "summary.json") == summary


@pytest.mark.parametrize(
    ("prerequisite_outcome", "composite_outcome", "expected"),
    [
        ("passed", "passed", "supported"),
        ("passed", "failed", "counterexample"),
        ("passed", "technical", "inconclusive"),
        ("failed", "passed", "inconclusive"),
    ],
)
def test_composite_verdict_requires_passed_prerequisites_in_same_repeat(
    prerequisite_outcome: str, composite_outcome: str, expected: str
) -> None:
    rows = [
        {
            "repeat": 1,
            "baf": "B1",
            "decomposition": [],
            "outcome": prerequisite_outcome,
        },
        {"repeat": 2, "baf": "B1", "decomposition": [], "outcome": "passed"},
        {
            "repeat": 1,
            "task_id": "C1",
            "baf": "C1",
            "decomposition": ["B1"],
            "outcome": composite_outcome,
        },
    ]
    [basis] = campaign_results._basis(rows)
    assert basis["verdict"] == expected


def test_import_rejects_mismatched_tasks_and_mutated_raw_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output, report = (
        tmp_path / "plan.json",
        tmp_path / "aggregate",
        tmp_path / "short.json",
    )
    config = pair("baseline", live=False)
    atomic_json(plan, {"pairs": [config]})
    atomic_json(report, fake_report(1, ("B1.1",), config["model_evidence"]))
    args = ("aggregate", output)
    assert (
        invoke(
            monkeypatch, *args, "--plan", plan, "--report", f"baseline/1/own={report}"
        )
        == 2
    )
    jsonl = tmp_path / "jsonl"
    import_args = ("--report", f"baseline/1/course={report}", "--jsonl", jsonl)
    jsonl.touch()
    assert invoke(monkeypatch, *args, *import_args) == 2
    assert read(output / "reports.json")["reports"] == {}
    jsonl.unlink()
    assert invoke(monkeypatch, *args, *import_args) == 0
    [projection] = jsonl.glob("baseline/*.jsonl")
    assert invoke(monkeypatch, *args, "--jsonl", jsonl) == 0
    previous_projection = projection.read_bytes() * 2
    projection.write_bytes(previous_projection)
    assert invoke(monkeypatch, *args, "--jsonl", jsonl) == 2
    assert projection.read_bytes() == previous_projection

    state = (output / "reports.json").read_bytes()
    report.write_bytes(report.read_bytes() + b"\n")
    second_projection = tmp_path / "second-jsonl"
    assert invoke(monkeypatch, *args, "--jsonl", second_projection) == 2
    assert (output / "reports.json").read_bytes() == state
    assert not second_projection.exists()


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
    config = pair("baseline", live=False)
    atomic_json(plan, {"pairs": [config]})
    report = fake_report(1, ("B1.1",), config["model_evidence"])
    [task] = report["tasks"]
    task["checker_status"] = checker_status
    task["result"]["execution_status"] = execution_status
    task["result"]["errors"] = [
        {"stage": "execution", "code": error_code, "message": "Исход выполнения"}
    ]
    report.update(
        course_model_status=course_model_status(
            report["tasks"], config["model_evidence"]
        ),
        **quality_totals(report["tasks"]),
    )
    atomic_json(report_path, report)

    assert (
        invoke(
            monkeypatch,
            "aggregate",
            output,
            "--plan",
            plan,
            "--report",
            f"baseline/1/course={report_path}",
            "--jsonl",
            tmp_path / "baf",
        )
        == 0
    )
    [result] = read(output / "summary.json")["pairs"]
    assert result["metrics"][outcome] == 1
    assert result["attempts"][0]["checker_status"] == checker_status
    assert "_jsonl" not in result["attempts"][0]
    [path] = (tmp_path / "baf").glob("baseline/*.jsonl")
    assert path.name == "20260101T100001.000000Z.jsonl"
    assert [json.loads(line) for line in path.read_bytes().splitlines()] == [
        {
            "task_id": "B1.1",
            "repeat": 1,
            "pass": {"passed": True, "failed": False}.get(outcome),
            "reason": "Исход выполнения" if outcome == "technical" else "ok",
            "tokens_in": 35,
            "tokens_out": 7,
            "seconds": 1,
            "outcome": outcome,
        }
    ]


def test_live_requires_exact_rating_before_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    first["model_evidence"]["comparison"] = "model_upper_bound"
    atomic_json(plan, {"pairs": [first, second]})
    assert invoke(monkeypatch, "run", plan, output) == 2
    assert not output.exists()


def test_live_rejects_retired_diagnostic_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    second["diagnostic"] = True
    atomic_json(plan, {"pairs": [first, second]})
    assert invoke(monkeypatch, "run", plan, output) == 2
    assert not output.exists()
    assert "Некорректные поля пары в плане" in capsys.readouterr().err


def test_live_requires_one_rating_threshold_for_all_pairs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    second["model_evidence"]["baseline_intelligence_index"] = 32
    atomic_json(plan, {"pairs": [first, second]})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    assert invoke(monkeypatch, "run", plan, output) == 2
    assert not output.exists()
    assert "должен быть общий порог" in capsys.readouterr().err


def test_live_requires_one_rating_across_revisions_of_the_same_harness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    second["harness_commit"] = "b" * 40
    second["model_evidence"].update(
        model_version=first["model_evidence"]["model_version"], intelligence_index=41
    )
    atomic_json(plan, {"pairs": [first, second]})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    assert invoke(monkeypatch, "run", plan, output) == 2
    assert not output.exists()
    assert "расходятся данные индекса" in capsys.readouterr().err


def fake_report(
    sequence: int, task_ids: Iterable[str], evidence: dict, *, failure: str = ""
) -> dict:
    actual_rows = []
    for index, task_id in enumerate(task_ids):
        uid = f"{100 * sequence + index:032x}"
        identity = {
            "task_id": task_id,
            "run_id": uid,
            "session_id": f"{5000 + 100 * sequence + index:032x}",
            "started_at": STARTED,
            "finished_at": FINISHED,
            "duration_s": 1,
            "evidence_status": "not_required",
        }
        model = evidence["model_version"]
        result = {
            **identity,
            "version": "v1",
            "trace_id": uid,
            "model": model,
            "observed_model": model,
            "provider_profile": "api",
            "provider_snapshot": {
                "name": "api",
                "model": model,
                "endpoint": "https://provider.example/v1",
                "protocol": "responses",
                "auth": "api_key",
                "api_key_env": "MODEL_API_KEY",
                "timeout_s": 180,
                "output_limit": 2048,
                "budget_mechanism": "observed-usage-v1",
                "budget_mode": "observed_usage",
                "enabled": True,
            },
            "execution_status": "success",
            "collection_status": "complete",
            "writers_stopped": True,
            "continuation_ready": True,
            "evidence": None,
            "errors": [],
            "tokens": {
                "limit": 30_000,
                "mode": "observed_usage",
                "output_limit": 2048,
                "over_target": False,
                "reserved": 0,
                "actual": 42,
                "input": 35,
                "output": 7,
                "cached": 0,
                "unknown_reason": None,
            },
            "provenance": {
                "codex_version": "0.159.3",
                "commit": HARNESS_COMMIT,
                "image_digest": "sha256:" + "a" * 64,
                "architecture": "arm64",
                "origin": "source_build",
            },
            "harness_provenance": {
                "name": "codex",
                "version": "0.159.3",
                "commit": HARNESS_COMMIT,
            },
            "last_seq": 1,
        }
        row = {
            **identity,
            "result": result,
            "trace_path": f"{uid}/trace.json",
            "artifact_path": f"{uid}/work",
            "files_status": "confirmed",
            "cleanup_status": "success",
            "cleanup": {
                "error": None,
                "export_drained": True,
                "server_status": "success",
                "tunnel_closed": True,
            },
            "checker_reason": "ok",
            "checker_status": "passed",
            "skip_reason": None,
            "errors": [],
        }
        if failure == "execution" and index == 1:
            row["checker_status"] = "not_run_execution_failed"
            row["checker_reason"] = None
            row["skip_reason"] = "Провайдер недоступен"
            result["execution_status"] = "provider_error"
        if failure == "cleanup" and index == 1:
            row["cleanup_status"] = "failed"
            row["cleanup"].update(server_status="failed", error="cleanup_unconfirmed")
        actual_rows.append(row)
    return {
        "version": "v1",
        "batch_id": f"{sequence:032x}",
        "provider_profile": "api",
        "started_at": STARTED,
        "finished_at": FINISHED,
        "tasks": actual_rows,
        "course_model_status": course_model_status(actual_rows, evidence),
        **quality_totals(actual_rows),
    }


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
            (task.id for task in tasks),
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
    projection = tmp_path / "jsonl"
    export_args = (*args, "--jsonl", projection)
    assert invoke(monkeypatch, *export_args) == (2 if crash_after_report else 1)
    if crash_after_report:
        assert not projection.exists()
        assert invoke(monkeypatch, *args, "--pair", "beta") == 2
        assert invoke(monkeypatch, *export_args) == 1
    [path] = projection.glob("alpha/*.jsonl")
    outcomes = [json.loads(line) for line in path.read_bytes().splitlines()]
    assert [(row["task_id"], row["outcome"], row["pass"]) for row in outcomes] == [
        ("B1.1", "passed", True),
        ("B1.2", "technical", None),
    ]
    assert not (projection / "beta").exists()
    assert len(calls) == 1
    assert invoke(monkeypatch, *args, "--pair", "beta") == 2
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


def test_live_selects_pair_in_unchanged_full_campaign(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    pairs = [
        {**pair(name, live=True), "token_env": token, "environment": environment()}
        for name, token in (("alpha", "TEST_ALPHA_TOKEN"), ("beta", "TEST_BETA_TOKEN"))
    ]
    atomic_json(plan, {"pairs": pairs})
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    datasets = campaign._dataset_tasks("all")
    monkeypatch.setattr(
        campaign,
        "_dataset_tasks",
        lambda _scope: {k: v[:1] for k, v in datasets.items()},
    )
    for key in ("TEST_ALPHA_TOKEN", "TEST_BETA_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    calls: list[tuple[str, str, str, str]] = []

    async def run(
        client: MountedClient,
        *,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        pair_id, repeat, dataset = results.parts[-3:]
        calls.append((pair_id, repeat, dataset, client.gateway_url))
        report = fake_report(len(calls), (task.id for task in tasks), model_evidence)
        if len(calls) == 1:
            report["tasks"][0].update(checker_status="failed", checker_reason="wrong")
            report.update(quality_totals(report["tasks"]))
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output, "--pair")
    projection = tmp_path / "jsonl"
    assert invoke(monkeypatch, *args, "unknown", "--jsonl", projection) == 2
    assert not output.exists()
    assert not projection.exists()
    monkeypatch.setenv("TEST_BETA_TOKEN", "beta-test-token-with-at-least-24-chars")
    assert (
        invoke(monkeypatch, *args, "codex+test-model-beta", "--jsonl", projection) == 0
    )
    assert not (projection / "alpha").exists()
    [beta_jsonl] = projection.glob("beta/*.jsonl")
    assert len(beta_jsonl.read_bytes().splitlines()) == 6
    assert "Пара beta. Слотов кампании с отчётами: 6/12." in capsys.readouterr().out
    beta_slots = [
        ("beta", str(repeat), dataset, pairs[1]["gateway"])
        for repeat in range(1, 4)
        for dataset in datasets
    ]
    assert calls == beta_slots
    partial = read(output / "summary.json")
    assert partial["registered_slots"] == 6
    assert partial["planned_slots"] == 12
    alpha, beta = partial["pairs"]
    assert alpha["metrics"]["missing"] == 6 and not alpha["countable"]
    assert beta["metrics"]["failed"] == 1 and beta["countable"]
    manifest_path = output / "manifest.json"
    manifest = manifest_path.read_bytes()
    saved = read(output / "reports.json")["reports"]
    assert invoke(monkeypatch, *args, "beta") == 0
    assert calls == beta_slots
    monkeypatch.delenv("TEST_BETA_TOKEN")
    monkeypatch.setenv("TEST_ALPHA_TOKEN", "alpha-test-token-with-at-least-24-chars")
    assert invoke(monkeypatch, *args, "alpha") == 0
    assert calls == beta_slots + [
        ("alpha", str(repeat), dataset, pairs[0]["gateway"])
        for repeat in range(1, 4)
        for dataset in datasets
    ]
    assert manifest_path.read_bytes() == manifest
    refs = read(output / "reports.json")["reports"]
    assert {slot: refs[slot] for slot in saved} == saved
    assert invoke(monkeypatch, "aggregate", output) == 0
    final = read(output / "summary.json")
    assert final["registered_slots"] == final["planned_slots"] == 12
    assert final["countable_pairs"] == 2


@pytest.mark.parametrize(
    "scenario",
    [
        "missing",
        "different",
        "same",
        "executor-only",
        "wrong-executor",
    ],
)
def test_full_campaign_only_counts_pairs_on_matching_attested_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scenario: str
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "live"
    first, second = pair("alpha", live=True), pair("beta", live=True)
    second["harness_commit"] = "b" * 40
    second["model_evidence"] = first["model_evidence"]
    if scenario != "missing":
        first["environment"], second["environment"] = environment(), environment()
        second["environment"]["harness_image_id"] = "sha256:" + "4" * 64
    if scenario == "different":
        second["environment"]["sandbox_image_id"] = "sha256:" + "3" * 64
    atomic_json(plan, {"pairs": [first, second]})
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    calls: list[Path] = []

    async def run(
        _client, *, results, tasks, model_evidence, **_kwargs
    ) -> tuple[Path, dict]:
        calls.append(results)
        report = fake_report(len(calls), (task.id for task in tasks), model_evidence)
        planned = first if results.parents[1].name == "alpha" else second
        for row in report["tasks"]:
            result = row["result"]
            if planned is second and scenario == "executor-only":
                result.pop("harness_provenance")
                continue
            result["harness_provenance"] = {
                "name": planned["harness"],
                "version": "0.159.3" if planned is first else "0.159.4",
                "commit": planned["harness_commit"],
            }
            if planned is second and scenario == "wrong-executor":
                result["provenance"]["commit"] = planned["harness_commit"]
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    if scenario == "different":
        assert invoke(monkeypatch, "run", plan, output) == 2
        assert not calls
        return
    if scenario == "executor-only":
        assert invoke(monkeypatch, "run", plan, output) == 1
        summary = read(output / "summary.json")
        executor_only = summary["pairs"][1]
        assert executor_only["metrics"]["technical"] == 27
        assert not executor_only["countable"]
        return
    if scenario == "wrong-executor":
        assert invoke(monkeypatch, "run", plan, output) == 2
        assert [path.parents[1].name for path in calls] == ["alpha", "alpha", "beta"]
        return
    assert invoke(monkeypatch, "run", plan, output) == 0
    summary = read(output / "summary.json")
    assert len(calls) == summary["registered_slots"] == 12
    assert summary["complete_model_qualified_pairs"] == 2
    assert summary["countable_pairs"] == (2 if scenario == "same" else 0)
    assert {pair["metrics"]["passed"] for pair in summary["pairs"]} == {117}
    assert summary["environment"]["verification"] == (
        "operator_attested" if scenario == "same" else "unconfirmed"
    )
    observed = summary["environment"]
    assert set(observed["codex_source_images"]) == {HARNESS_COMMIT}
    assert set(observed["reported_harnesses"]) == {
        f"codex:{config['harness_commit']}" for config in (first, second)
    }


@pytest.mark.parametrize(
    ("include_luna", "observation", "provider_auth"),
    [
        (False, "matching", "api_key"),
        (True, "matching", "api_key"),
        (True, "missing_model", "api_key"),
        (True, "different_model", "api_key"),
        (False, "zero_output", "api_key"),
        (True, "zero_output", "api_key"),
        (True, "matching", "siwc"),
        (True, "matching", "mixed"),
        (True, "different_token_limit", "mixed"),
        (True, "different_output_limit", "api_key"),
    ],
)
def test_full_campaign_separates_measurement_from_eligibility(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    include_luna: bool,
    observation: str,
    provider_auth: str,
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "matrix"
    harness = {"name": "codex", "version": "0.159.3", "commit": HARNESS_COMMIT}
    model_specs = {
        "terra": ("gpt-6.1-terra", 38),
        "deepseek": ("deepseek/deepseek-v4.1-flash-1017", 32),
        "luna": ("gpt-6-luna", 18),
        "sol": ("gpt-6.1-sol", 46),
    }
    configs = {}
    for profile in ("terra", "deepseek", "luna" if include_luna else "sol"):
        model, rating = model_specs[profile]
        name = f"codex-{profile}"
        config = pair(name, live=True)
        config.update(
            profile=profile,
            gateway="http://127.0.0.1:8080",
            environment=environment(),
        )
        config["model_evidence"].update(
            model_version=model,
            intelligence_index=rating,
            source=f"https://artificialanalysis.ai/models/{model.replace('.', '-')}",
            baseline_model_version="DeepSeek V4.1 Flash 1017 (Max)",
            baseline_intelligence_index=32,
            baseline_source="https://artificialanalysis.ai/models/deepseek-v4-1-flash-1017",
        )
        configs[name] = config
    atomic_json(plan, {"pairs": list(configs.values())})
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    calls: list[str] = []
    pair_with_fault = list(configs)[2]

    async def run(
        _client: MountedClient,
        *,
        profile: str,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        pair_id = results.parents[1].name
        calls.append(pair_id)
        report = fake_report(len(calls), (task.id for task in tasks), model_evidence)
        report["provider_profile"] = profile
        siwc = provider_auth == "siwc" or (
            provider_auth == "mixed" and profile != "deepseek"
        )
        for row in report["tasks"]:
            result = row["result"]
            result.update(harness_provenance=harness, provider_profile=profile)
            result["provider_snapshot"]["name"] = profile
            if siwc:
                result["provider_snapshot"].update(
                    endpoint="https://api.openai.com/v1",
                    auth="siwc",
                    api_key_env=None,
                    output_limit=None,
                )
                result["tokens"]["output_limit"] = None
            if observation == "different_token_limit" and profile == "deepseek":
                result["tokens"]["limit"] += 1
            if observation == "different_output_limit" and profile == "deepseek":
                result["provider_snapshot"]["output_limit"] += 1
                result["tokens"]["output_limit"] += 1
        report["course_model_status"] = course_model_status(
            report["tasks"], model_evidence
        )
        if pair_id == pair_with_fault and calls.count(pair_id) == 1:
            result = report["tasks"][0]["result"]
            if observation == "missing_model":
                result.pop("observed_model")
            elif observation == "different_model":
                result["observed_model"] = "different-model"
            elif observation == "zero_output":
                for row in report["tasks"]:
                    row["result"]["tokens"].update(actual=35, output=0)
                report["course_model_status"] = course_model_status(
                    report["tasks"], model_evidence
                )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output)
    if observation in ("different_token_limit", "different_output_limit"):
        assert invoke(monkeypatch, *args) == 2
        assert len(calls) == 3
        return
    if observation == "different_model":
        assert invoke(monkeypatch, *args) == 2
        assert len(calls) == 5
        return
    if observation == "missing_model":
        assert invoke(monkeypatch, *args) == 1
        assert len(calls) == 5
        summary = read(output / "summary.json")
        third_pair = summary["pairs"][2]
        assert third_pair["metrics"]["technical"] == 1
        assert invoke(monkeypatch, *args) == 1
        assert calls.count(pair_with_fault) == 6
        return
    expected_slots = 6 * len(configs)
    if observation == "zero_output":
        assert invoke(monkeypatch, *args) == 1
        assert len(calls) == 5
        error = capsys.readouterr().err
        assert f"{pair_with_fault}/1/course" in error
        assert "Нет подтверждённого ответа модели" in error
        assert invoke(monkeypatch, *args) == 1
        assert len(calls) == expected_slots
        assert invoke(monkeypatch, *args) == 1
        assert len(calls) == expected_slots
        assert (
            f"Нет подтверждённого ответа модели в пачках {pair_with_fault}/1/course"
            in capsys.readouterr().err
        )
        summary = read(output / "summary.json")
        assert summary["registered_slots"] == summary["planned_slots"]
        assert {entry["metrics"]["passed"] for entry in summary["pairs"]} == {117}
        return
    assert invoke(monkeypatch, *args) == 0
    summary = read(output / "summary.json")
    assert len(calls) == summary["registered_slots"] == expected_slots
    assert (
        summary["model_confirmed_pairs"]
        == summary["countable_pairs"]
        == (2 if include_luna else 3)
    )
    assert {entry["metrics"]["passed"] for entry in summary["pairs"]} == {117}
    snapshots = summary["environment"]["providers"]
    assert {snapshot["auth"] for snapshot in snapshots.values()} == (
        {"api_key", "siwc"} if provider_auth == "mixed" else {provider_auth}
    )
    model_limits = summary["environment"]["model_limits"]
    if provider_auth == "mixed":
        assert "output_limit" not in model_limits
        assert snapshots["codex-terra"]["output_limit"] is None
        assert snapshots["codex-deepseek"]["output_limit"] == 2048
    else:
        assert model_limits["output_limit"] == (
            None if provider_auth == "siwc" else 2048
        )
    countable = {entry["id"] for entry in summary["pairs"] if entry["countable"]}
    assert countable == {
        name
        for name, config in configs.items()
        if config["model_evidence"]["intelligence_index"] >= 32
    }
    assert invoke(monkeypatch, *args) == 0
    assert len(calls) == expected_slots
    raw_refs = read(output / "reports.json")["reports"]
    imported = tmp_path / "imported"
    imports = [
        argument
        for slot, (ref,) in raw_refs.items()
        for argument in ("--report", f"{slot}={output / ref['path']}")
    ]
    assert invoke(monkeypatch, "aggregate", imported, "--plan", plan, *imports) == 0
    offline = read(imported / "summary.json")
    assert offline["countable_pairs"] == 0
    assert {entry["metrics"]["passed"] for entry in offline["pairs"]} == {117}


@pytest.mark.parametrize(
    "retry_outcome", ["success", "provider_error", "saved_report", "wrong_subset"]
)
def test_live_continues_one_provider_stop_without_remeasuring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, retry_outcome: str
) -> None:
    plan, original, output = (tmp_path / name for name in ("plan", "original", "copy"))
    atomic_json(plan, {"pairs": [pair("alpha", live=True), pair("beta", live=True)]})
    files = {"baf/runner/campaign.py": "1" * 64, "baf/datasets.yaml": "2" * 64}

    def source() -> dict:
        return {
            "client_commit": CLIENT_COMMIT,
            "client_source_sha256": campaign._source_digest(files),
        }

    snapshot = tmp_path / "source.json"
    atomic_json(snapshot, {"source": source(), "campaign_files": files.copy()})
    monkeypatch.setattr(campaign, "_source", source)
    monkeypatch.setattr(campaign, "_source_files", files.copy)
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    dataset = campaign._dataset_tasks("course")["course"][:3]
    monkeypatch.setattr(campaign, "_dataset_tasks", lambda _scope: {"course": dataset})
    calls: list[tuple[str, ...]] = []

    async def run(
        _client: MountedClient,
        *,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        calls.append(tuple(task.id for task in tasks))
        first = len(calls) == 1
        retry = len(calls) == 2
        second_failure = retry and retry_outcome == "provider_error"
        reported = (
            tuple(task.id for task in dataset)
            if retry and retry_outcome == "wrong_subset"
            else calls[-1]
        )
        report = fake_report(len(calls), reported, model_evidence)
        if first or second_failure:
            index = 1 if first else 0
            failed, unstarted = report["tasks"][index:]
            failed.update(
                checker_status="not_run_execution_failed",
                checker_reason=None,
                skip_reason="Провайдер недоступен",
            )
            failed["result"]["execution_status"] = "provider_error"
            unstarted.update(_row(tasks[-1], smoke=False))
            report.update(quality_totals(report["tasks"]))
            report["course_model_status"] = course_model_status(
                report["tasks"], model_evidence
            )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        if retry and retry_outcome == "saved_report":
            raise OSError("Сбой после сохранения отчёта")
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    options = ("--scope", "course", "--repeats", "1")
    original_args = ("run", plan, original, *options, "--pair", "alpha")
    assert invoke(monkeypatch, *original_args) == 1
    frozen = {
        path.relative_to(original): path.read_bytes()
        for path in original.rglob("*.json")
    }
    shutil.copytree(original, output)
    files["baf/runner/campaign.py"] = "3" * 64
    files["baf/datasets.yaml"] = "4" * 64
    args = ("run", plan, output, *options, "--pair")
    assert invoke(monkeypatch, *args, "alpha") == 2
    assert len(calls) == 1
    select = (
        "--continue-after",
        f"alpha/1/course/{dataset[1].id}",
        "--previous-source",
        snapshot,
    )
    assert invoke(monkeypatch, *args, "alpha", *select) == 2
    assert not (output / "continuation.json").exists()
    files["baf/datasets.yaml"] = "2" * 64
    statuses = {"success": 0, "provider_error": 1, "saved_report": 2, "wrong_subset": 2}
    assert invoke(monkeypatch, *args, "alpha", *select) == statuses[retry_outcome]
    if retry_outcome in {"saved_report", "wrong_subset"}:
        assert (output / "reports.json").read_bytes() == frozen[Path("reports.json")]
        assert invoke(monkeypatch, *args, "alpha") == (
            0 if retry_outcome == "saved_report" else 2
        )
        assert len(calls) == 2
    if retry_outcome == "wrong_subset":
        assert invoke(monkeypatch, *args, "beta") == 2
        assert len(calls) == 2
        return
    retry_fails = retry_outcome == "provider_error"
    assert calls == [
        tuple(task.id for task in dataset),
        tuple(task.id for task in dataset[1:]),
    ]
    assert {name: (original / name).read_bytes() for name in frozen} == frozen
    assert (output / "manifest.json").read_bytes() == frozen[Path("manifest.json")]
    old_ref = read(original / "reports.json")["reports"]["alpha/1/course"][0]
    new_refs = read(output / "reports.json")["reports"]["alpha/1/course"]
    assert len(new_refs) == 2 and new_refs[0] == old_ref
    assert (output / old_ref["path"]).read_bytes() == frozen[Path(old_ref["path"])]
    assert invoke(monkeypatch, "aggregate", output) == 0
    partial = read(output / "summary.json")
    assert partial["continuation"]["source"] == source()
    alpha, beta = partial["pairs"]
    assert alpha["metrics"]["passed"] == (1 if retry_fails else 3)
    assert alpha["metrics"]["technical"] == int(retry_fails)
    assert beta["metrics"]["missing"] == 3
    assert invoke(monkeypatch, *args, "alpha", *select) == 2
    assert len(calls) == 2
    assert invoke(monkeypatch, *args, "beta") == (2 if retry_fails else 0)
    assert len(calls) == (2 if retry_fails else 3)


@pytest.mark.parametrize("second_retry_fails", [False, True])
def test_live_authorizes_a_second_distinct_slot_after_verified_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, second_retry_fails: bool
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "campaign"
    pairs = [
        {**pair(name, live=True), "environment": environment()}
        for name in ("alpha", "beta")
    ]
    atomic_json(plan, {"pairs": pairs})
    files = {"baf/runner/campaign.py": "1" * 64}

    def source() -> dict:
        return {
            "client_commit": CLIENT_COMMIT,
            "client_source_sha256": campaign._source_digest(files),
        }

    monkeypatch.setattr(campaign, "_source", source)
    monkeypatch.setattr(campaign, "_source_files", files.copy)
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    datasets = {
        name: tasks[:3] for name, tasks in campaign._dataset_tasks("all").items()
    }
    monkeypatch.setattr(campaign, "_dataset_tasks", lambda _scope: datasets)
    calls: list[tuple[str, ...]] = []

    async def run(
        _client: MountedClient,
        *,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        ids = tuple(task.id for task in tasks)
        calls.append(ids)
        index = len(calls)
        report = fake_report(
            index, ids, model_evidence, failure="execution" if index == 1 else ""
        )
        if index == 3 or (index == 4 and second_retry_fails):
            row = report["tasks"][-2]
            row["cleanup_status"] = "failed"
            row["cleanup"].update(error="cleanup_unconfirmed", server_status="failed")
            row["errors"] = [
                {"stage": "cleanup", "code": "cleanup_failed", "message": "cleanup"}
            ]
            row["result"].update(
                harness_released=False,
                proxy_closed=True,
                native_continuation_safe=True,
                continuation_ready=False,
                errors=[
                    {
                        "stage": "execution",
                        "code": "relay_shutdown_unconfirmed",
                        "message": "relay",
                    }
                ],
            )
        if index in {1, 3} or (index == 4 and second_retry_fails):
            report["tasks"][-1] = _row(tasks[-1], smoke=False)
            report.update(quality_totals(report["tasks"]))
            report["course_model_status"] = course_model_status(
                report["tasks"], model_evidence
            )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output, "--repeats", "1", "--pair", "alpha")
    base_proof = tmp_path / "base-source.json"
    atomic_json(base_proof, {"source": source(), "campaign_files": files.copy()})
    assert invoke(monkeypatch, *args) == 1
    initial_manifest = (output / "manifest.json").read_bytes()
    course_slot = "alpha/1/course"
    own_slot = "alpha/1/own"
    first_task = f"{course_slot}/{datasets['course'][1].id}"
    failed_task = f"{own_slot}/{datasets['own'][1].id}"
    files["baf/runner/campaign.py"] = "2" * 64
    assert (
        invoke(
            monkeypatch,
            *args,
            "--continue-after",
            first_task,
            "--previous-source",
            base_proof,
        )
        == 1
    )
    previous_phase = (output / "continuation.json").read_bytes()
    previous_refs = read(output / "reports.json")["reports"]
    frozen_rows = {
        ref["path"]: (output / ref["path"]).read_bytes()
        for refs in previous_refs.values()
        for ref in refs
    }
    old_report = read(output / previous_refs[own_slot][0]["path"])
    row = old_report["tasks"][1]
    phase_one_proof = tmp_path / "phase-one-source.json"
    atomic_json(phase_one_proof, {"source": source(), "campaign_files": files.copy()})
    files["baf/runner/campaign.py"] = "3" * 64
    assert invoke(monkeypatch, *args) == 2
    second_args = (
        *args,
        "--continue-after",
        failed_task,
        "--previous-source",
        phase_one_proof,
    )
    assert invoke(monkeypatch, *second_args) == 2
    diagnostic_path = tmp_path / "diagnostic.json"
    cleanup_path = tmp_path / "cleanup.json"
    cleanup = {
        "resources_zero": dict.fromkeys(campaign.CLEANUP_SCOPES, 0),
        "no_active_containers": True,
        "sandbox_alias_unchanged": environment()["sandbox_image_id"],
        "finished_at_msk": "2026-01-01T13:00:02+03:00",
        "unchanged_diagnostics_sha256": {
            "summary.json": campaign.sha256((output / "summary.json").read_bytes())
        },
    }
    diagnostic = {
        "run_id": row["run_id"],
        "session_id": "0" * 32,
        "actual_run_scoped_resources": {"containers": 0, "running": 0, "volumes": 0},
        "client_cleanup_flags": {
            key: row["cleanup"][key]
            for key in ("server_status", "export_drained", "tunnel_closed")
        },
        "report_flags": {
            key: row["result"][key]
            for key in (
                "harness_released",
                "native_continuation_safe",
                "writers_stopped",
                "proxy_closed",
                "continuation_ready",
            )
        },
        "receipt": {
            "receipt_present": True,
            "phase": "failed",
            "cleanup_error": "harness_cleanup_unconfirmed",
            "snapshot_execution": "success",
            "snapshot_released": False,
            "snapshot_continuation_safe": True,
        },
    }

    def write_proof() -> None:
        atomic_json(diagnostic_path, diagnostic)
        cleanup["unchanged_diagnostics_sha256"][diagnostic_path.name] = campaign.sha256(
            diagnostic_path.read_bytes()
        )
        atomic_json(cleanup_path, cleanup)

    proof_args = (*second_args, "--cleanup-proof", cleanup_path)
    write_proof()
    assert invoke(monkeypatch, *proof_args) == 2
    diagnostic["session_id"] = row["session_id"]
    cleanup["resources_zero"]["owned_workspace_plugins"] = 1
    write_proof()
    assert invoke(monkeypatch, *proof_args) == 2
    cleanup["resources_zero"]["owned_workspace_plugins"] = 0
    diagnostic["receipt"]["snapshot_released"] = True
    write_proof()
    assert invoke(monkeypatch, *proof_args) == 2
    diagnostic["receipt"]["snapshot_released"] = False
    write_proof()
    assert not (output / "continuation-2.json").exists()
    assert len(calls) == 3
    assert invoke(monkeypatch, *proof_args) == (1 if second_retry_fails else 0)
    assert len(calls) == 4
    assert calls[-1] == tuple(task.id for task in datasets["own"][1:])
    assert (output / "manifest.json").read_bytes() == initial_manifest
    assert (output / "continuation.json").read_bytes() == previous_phase
    assert {name: (output / name).read_bytes() for name in frozen_rows} == frozen_rows
    second = read(output / "continuation-2.json")
    assert second["previous_phase_sha256"] == campaign.sha256(previous_phase)
    assert second["cleanup_proof"]["attestation_sha256"] == campaign.sha256(
        cleanup_path.read_bytes()
    )
    refs = read(output / "reports.json")["reports"]
    assert refs[course_slot] == previous_refs[course_slot]
    assert len(refs[own_slot]) == 2 and refs[own_slot][0] == previous_refs[own_slot][0]
    assert invoke(monkeypatch, "aggregate", output) == 0
    summary = read(output / "summary.json")
    assert len(summary["continuation_history"]) == 2
    assert invoke(monkeypatch, *proof_args) == 2
    assert invoke(monkeypatch, *args) == (2 if second_retry_fails else 0)
    assert len(calls) == 4


def test_parallel_continuation_replaces_only_technical_and_unstarted_tasks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output, proof = (tmp_path / name for name in ("plan", "output", "proof"))
    configs = [pair(name, live=True) for name in ("alpha", "beta")]
    for config in configs:
        config["environment"] = environment()
    atomic_json(plan, {"pairs": configs})
    files = {
        "baf/datasets.yaml": "1" * 64,
        "baf/runner/campaign.py": "2" * 64,
        "services/sandbox_manager/tunnel.py": "3" * 64,
    }

    def source() -> dict:
        return {
            "client_commit": CLIENT_COMMIT,
            "client_source_sha256": campaign._source_digest(files),
        }

    atomic_json(proof, {"source": source(), "campaign_files": files.copy()})
    monkeypatch.setattr(campaign, "_source", source)
    monkeypatch.setattr(campaign, "_source_files", files.copy)
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    dataset = campaign._dataset_tasks("course")["course"][:4]
    monkeypatch.setattr(campaign, "_dataset_tasks", lambda _scope: {"course": dataset})
    calls = []

    async def run(
        _client: MountedClient,
        *,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        jobs: int,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        assert jobs == 4
        calls.append((results.parents[1].name, tuple(task.id for task in tasks)))
        report = fake_report(len(calls), calls[-1][1], model_evidence)
        report["jobs"] = jobs
        if len(calls) == 2:
            technical, _, rejected, unstarted = report["tasks"]
            technical.update(checker_status="failed", checker_reason="Бюджет")
            technical["result"].update(
                execution_status="budget_exceeded",
                errors=[
                    {"stage": "execution", "code": "transport_error", "message": "EOF"},
                    {
                        "stage": "provider",
                        "code": "budget_exceeded",
                        "message": "Бюджет",
                    },
                ],
                continuation_ready=False,
                proxy_closed=True,
                harness_released=True,
                native_continuation_safe=False,
            )
            rejected.update(checker_status="failed", checker_reason="Принят к оценке")
            unstarted.update(_row(tasks[-1], smoke=False))
            report.update(stopped_after=3, **quality_totals(report["tasks"]))
            report["course_model_status"] = course_model_status(
                report["tasks"], model_evidence
            )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output, "--scope", "course", "--repeats", "2", "--jobs", "4")
    assert invoke(monkeypatch, *args) == 1
    assert len(calls) == 2
    originals = {
        path: path.read_bytes()
        for path in [output / "manifest.json", *output.glob("raw/**/report.json")]
    }
    assert invoke(monkeypatch, *args) == 2
    files["services/sandbox_manager/tunnel.py"] = "4" * 64
    select = (
        "--continue-after",
        f"beta/1/course/{dataset[0].id}",
        "--previous-source",
        proof,
    )
    files["baf/datasets.yaml"] = "5" * 64
    assert invoke(monkeypatch, *args, *select) == 2
    files["baf/datasets.yaml"] = "1" * 64
    configs[0]["environment"]["limits"]["pids"] += 1
    atomic_json(plan, {"pairs": configs})
    assert invoke(monkeypatch, *args, *select) == 2
    configs[0]["environment"] = environment()
    atomic_json(plan, {"pairs": configs})
    assert len(calls) == 2 and not (output / "continuation.json").exists()
    assert invoke(monkeypatch, *args, *select) == 0
    assert calls[2:] == [
        ("beta", (dataset[0].id, dataset[-1].id)),
        ("alpha", tuple(task.id for task in dataset)),
        ("beta", tuple(task.id for task in dataset)),
    ]
    assert {path: path.read_bytes() for path in originals} == originals
    summary = read(output / "summary.json")
    assert summary["continuation"]["source_changes"] == {
        "services/sandbox_manager/tunnel.py": {"before": "3" * 64, "after": "4" * 64}
    }
    first_repeat = summary["pairs"][1]["by_repeat"]["1"]
    assert (
        first_repeat["passed"],
        first_repeat["failed"],
        first_repeat["technical"],
    ) == (3, 1, 0)
    refs = read(output / "reports.json")["reports"]["beta/1/course"]
    assert len(refs) == 2 and refs[0]["path"].startswith("raw/")
    assert refs[1]["path"].startswith("continued/")
    assert invoke(monkeypatch, *args, *select) == 0
    assert invoke(monkeypatch, "aggregate", output) == 0
    assert len(calls) == 5


def test_parallel_campaign_pins_jobs_and_rejects_mixed_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan, output = tmp_path / "plan.json", tmp_path / "parallel"
    pairs = [pair(name, live=True) for name in ("alpha", "beta")]
    atomic_json(plan, {"pairs": pairs})
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    tasks = campaign._dataset_tasks("course")["course"][:2]
    monkeypatch.setattr(campaign, "_dataset_tasks", lambda _scope: {"course": tasks})
    observed: list[int] = []

    async def run(
        _client: MountedClient,
        *,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        jobs: int,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        observed.append(jobs)
        report = fake_report(len(observed), (task.id for task in tasks), model_evidence)
        report["jobs"] = jobs
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = ("run", plan, output, "--scope", "course", "--repeats", "1")
    assert invoke(monkeypatch, *args, "--jobs", "2") == 2
    assert invoke(monkeypatch, *args, "--pair", "alpha", "--jobs", "2") == 2
    assert not output.exists() and not observed
    atomic_json(
        plan, {"pairs": [{**config, "environment": environment()} for config in pairs]}
    )
    assert invoke(monkeypatch, *args, "--pair", "alpha", "--jobs", "2") == 0
    assert observed == [2]
    assert read(output / "manifest.json")["jobs"] == 2
    assert invoke(monkeypatch, "aggregate", output) == 0
    assert read(output / "summary.json")["jobs"] == 2
    for jobs in ("1", "3"):
        assert invoke(monkeypatch, *args, "--pair", "beta", "--jobs", jobs) == 2
    registry_path = output / "reports.json"
    registry = read(registry_path)
    reference = registry["reports"]["alpha/1/course"][0]
    path = output / reference["path"]
    report = read(path)
    del report["jobs"]
    atomic_json(path, report)
    reference["sha256"] = campaign.sha256(path.read_bytes())
    atomic_json(registry_path, registry)
    assert invoke(monkeypatch, *args, "--pair", "beta", "--jobs", "2") == 2
    assert observed == [2]


@pytest.mark.parametrize("recovery", ["saved_report", "exhausted", "unsafe"])
def test_fresh_campaign_recovers_only_clean_transports_with_bounded_attempts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recovery: str
) -> None:
    plan = campaign.ROOT / "baf/PLAN.json"
    output = tmp_path / "output"
    attestation = tmp_path / "environment.json"
    atomic_json(attestation, environment())
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    calls: list[tuple[str, tuple[str, ...]]] = []

    async def run(
        _client: MountedClient,
        *,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        profile: str,
        jobs: int,
        allow_recovery: bool,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        assert (
            jobs == 4 and allow_recovery and {task.timeout_s for task in tasks} == {600}
        )
        folder = str(results.relative_to(output))
        task_ids = tuple(task.id for task in tasks)
        calls.append((folder, task_ids))
        report = fake_report(len(calls), task_ids, model_evidence)
        report.update(jobs=jobs, provider_profile=profile)
        for row in report["tasks"]:
            row["result"]["provider_profile"] = profile
            row["result"]["provider_snapshot"]["name"] = profile
        initial = len(calls) == 1
        retried = folder.startswith("retried/")
        if initial or (retried and recovery == "exhausted"):
            technical = report["tasks"][0]
            technical.update(
                checker_status="not_run_execution_failed",
                checker_reason="Транспорт",
                skip_reason="Сбой транспорта",
            )
            report["stopped_after"] = len(tasks)
            technical["result"].update(
                execution_status="budget_exceeded",
                errors=[
                    {"stage": "execution", "code": "transport_error", "message": "EOF"},
                    {
                        "stage": "provider",
                        "code": "budget_exceeded",
                        "message": "Бюджет",
                    },
                ],
                proxy_closed=True,
                harness_released=recovery != "unsafe",
                native_continuation_safe=False,
                continuation_ready=False,
            )
            if initial and recovery == "saved_report":
                technical["result"]["tokens"].update(
                    actual=None,
                    input=None,
                    output=None,
                    cached=None,
                    over_target=None,
                    unknown_reason="Транспорт",
                )
            if initial:
                budget = report["tasks"][1]
                budget["result"].update(
                    execution_status="budget_exceeded", continuation_ready=False
                )
                timeout = report["tasks"][2]
                timeout["result"].update(
                    execution_status="timeout",
                    continuation_ready=False,
                    proxy_closed=True,
                    harness_released=True,
                )
        report.update(quality_totals(report["tasks"]))
        report["course_model_status"] = course_model_status(
            report["tasks"], model_evidence
        )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        if retried and recovery == "saved_report":
            raise OSError("Сбой после записи отчёта повтора")
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    args = (
        "run",
        plan,
        output,
        "--environment",
        attestation,
        "--jobs",
        "4",
        "--technical-retries",
        "2",
        "--attempt-timeout",
        "600",
    )
    if recovery == "saved_report":
        assert invoke(monkeypatch, *args) == 2
        assert len(calls) == 2
    expected_status = 0 if recovery == "saved_report" else 1
    assert invoke(monkeypatch, *args) == expected_status
    first_slot = "codex-terra/1/course"
    report_index = read(output / "reports.json")["reports"]
    summary = read(output / "summary.json")
    assert summary["schedule_complete"] is (recovery != "unsafe")
    assert summary["measurements_complete"] is (recovery == "saved_report")
    assert summary["exhausted_technical_attempts"] == int(recovery == "exhausted")
    first_report = read(output / report_index[first_slot][0]["path"])
    assert first_report["tasks"][0]["result"]["errors"][0]["code"] == "transport_error"
    if recovery == "unsafe":
        assert len(calls) == len(report_index[first_slot]) == 1
    else:
        retries = 2 if recovery == "exhausted" else 1
        assert len(report_index) == 18
        assert len(report_index[first_slot]) == 1 + retries
        assert calls[1 : 1 + retries] == [
            (f"retried/{round_no}/{first_slot}", ("B1.1",))
            for round_no in range(1, retries + 1)
        ]
        assert sum(len(tasks) for _, tasks in calls) == 351 + retries
        assert summary["pairs"][0]["metrics"]["failed"] == 2
        assert summary["physical_executions"] == {
            "attempts": 351 + retries,
            "retry_attempts": retries,
            "known_tokens": (351 + retries - int(recovery == "saved_report")) * 42,
            "unknown_usage": int(recovery == "saved_report"),
        }
        rows = summary["pairs"][0]["attempts"][:3]
        assert [row["checker_status"] for row in rows] == [
            "not_run_execution_failed" if recovery == "exhausted" else "passed",
            "passed",
            "passed",
        ]
        assert [row["measurement_error"] for row in rows[1:]] == [
            "budget_exceeded",
            "timeout",
        ]
    call_count = len(calls)
    assert invoke(monkeypatch, *args) == expected_status
    assert len(calls) == call_count
    assert invoke(monkeypatch, "aggregate", output) == 0
    assert read(output / "manifest.json")["attempt_timeout_s"] == 600


def test_campaign_plan_runs_all_profiles_on_one_gateway_with_four_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = campaign.ROOT / "baf/PLAN.json"
    output = tmp_path / "parallel"
    attestation = tmp_path / "environment.json"
    atomic_json(attestation, environment())
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    calls: list[tuple[str, str, str]] = []
    active = False

    async def run(
        client: MountedClient,
        *,
        profile: str,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        jobs: int,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        nonlocal active
        assert not active and jobs == 4
        assert client.gateway_url == "http://127.0.0.1:8080"
        active = True
        await asyncio.sleep(0)
        calls.append((profile, results.parent.name, results.name))
        report = fake_report(len(calls), (task.id for task in tasks), model_evidence)
        report.update(jobs=jobs, provider_profile=profile)
        for row in report["tasks"]:
            row["result"]["provider_profile"] = profile
            row["result"]["provider_snapshot"]["name"] = profile
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        active = False
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    assert invoke(monkeypatch, "run", plan, output, "--jobs", "4") == 2
    split_plan = tmp_path / "split-plan.json"
    split = read(plan)
    split["pairs"][0]["gateway"] = "http://127.0.0.1:8081"
    atomic_json(split_plan, split)
    assert (
        invoke(monkeypatch, "run", split_plan, output, "--environment", attestation)
        == 2
    )
    assert not calls
    assert (
        invoke(
            monkeypatch,
            "run",
            plan,
            output,
            "--jobs",
            "4",
            "--environment",
            attestation,
        )
        == 0
    )
    assert calls == [
        (profile, str(repeat), dataset)
        for repeat in range(1, 4)
        for profile in ("terra", "luna", "deepseek")
        for dataset in ("course", "own")
    ]
    manifest = read(output / "manifest.json")
    assert {pair["gateway"] for pair in manifest["pairs"]} == {"http://127.0.0.1:8080"}
    assert all(pair["environment"] == environment() for pair in manifest["pairs"])
    summary = read(output / "summary.json")
    assert {pair["metrics"]["passed"] for pair in summary["pairs"]} == {117}
    assert summary["countable_pairs"] == 2


@pytest.mark.parametrize("wrong_model", [False, True])
def test_fresh_campaign_advances_after_a_slot_with_only_proven_timeouts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, wrong_model: bool
) -> None:
    output = tmp_path / "output"
    plan = campaign.ROOT / "baf/PLAN.json"
    attestation = tmp_path / "environment.json"
    atomic_json(attestation, environment())
    monkeypatch.setattr(campaign, "_source", lambda: {"client_commit": CLIENT_COMMIT})
    monkeypatch.setenv("CLIENT_TOKEN", "test-token-with-more-than-24-characters")
    tasks = campaign._dataset_tasks("course")["course"][:2]
    monkeypatch.setattr(campaign, "_dataset_tasks", lambda _scope: {"course": tasks})
    profiles = []

    async def run(
        _client: MountedClient,
        *,
        profile: str,
        results: Path,
        tasks: tuple[Task, ...],
        model_evidence: dict,
        jobs: int,
        **_kwargs: object,
    ) -> tuple[Path, dict]:
        profiles.append(profile)
        report = fake_report(len(profiles), (task.id for task in tasks), model_evidence)
        report.update(jobs=jobs, provider_profile=profile)
        for index, row in enumerate(report["tasks"]):
            result = row["result"]
            result["provider_profile"] = profile
            result["provider_snapshot"]["name"] = profile
            if profile == "terra":
                row.update(
                    checker_status="not_run_execution_failed",
                    checker_reason="Таймаут",
                    skip_reason="Таймаут",
                )
                result.update(
                    execution_status="timeout",
                    proxy_closed=True,
                    harness_released=True,
                    native_continuation_safe=False,
                    continuation_ready=False,
                    errors=[
                        {"stage": "execution", "code": "timeout", "message": "Deadline"}
                    ],
                )
                if index:
                    result["errors"].append(
                        {
                            "stage": "provider",
                            "code": "upstream_generation_timeout",
                            "message": "Deadline",
                        }
                    )
                result.pop("observed_model")
                if wrong_model:
                    result["observed_model"] = "different-model"
                result["tokens"].update(
                    actual=None,
                    input=None,
                    output=None,
                    cached=None,
                    over_target=None,
                    unknown_reason="Таймаут до ответа",
                )
        if profile == "terra":
            report["stopped_after"] = len(tasks)
        report.update(quality_totals(report["tasks"]))
        report["course_model_status"] = course_model_status(
            report["tasks"], model_evidence
        )
        path = results / report["batch_id"] / "report.json"
        path.parent.mkdir()
        atomic_json(path, report)
        return path, report

    monkeypatch.setattr(campaign, "run_mounted_batch", run)
    status = invoke(
        monkeypatch,
        "run",
        plan,
        output,
        "--environment",
        attestation,
        "--scope",
        "course",
        "--repeats",
        "1",
        "--jobs",
        "4",
        "--technical-retries",
        "2",
    )
    if wrong_model:
        assert status == 2 and profiles == ["terra"]
        assert not read(output / "reports.json")["reports"]
        return
    assert status == 0
    assert profiles == ["terra", "luna", "deepseek"]
    summary = read(output / "summary.json")
    assert summary["schedule_complete"] and summary["measurements_complete"]
    terra = summary["pairs"][0]
    assert terra["model_status"] == "unconfirmed" and not terra["countable"]
    assert terra["metrics"]["failed"] == 2 and terra["metrics"]["technical"] == 0
    assert [row["measured_timeout"] for row in terra["attempts"]] == [
        "timeout",
        "upstream_generation_timeout",
    ]
    assert terra["physical_executions"]["unknown_usage"] == 2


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
        report = fake_report(1, (task.id for task in tasks), model_evidence)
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

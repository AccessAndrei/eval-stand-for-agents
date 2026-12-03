"""Оркестратор сохраняет итог каждой группы и подтверждение очистки."""

import json
import subprocess
from pathlib import Path

import pytest

from tests.infra import offline_suite


def test_existing_project_is_rejected_before_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[list[str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, "owned-resource\n", "")

    monkeypatch.setattr(subprocess, "run", run)
    report = offline_suite.Suite(tmp_path / "suite").run()
    assert report["error"] == "existing_project_resources"
    assert report["cleanup"] == {"status": "not_started"}
    assert report["groups"] == dict.fromkeys(offline_suite.GROUPS["all"])
    assert all("up" not in call and "down" not in call for call in calls)


def test_running_builder_blocks_offline_suite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[list[str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        calls.append(command)
        output = "Status:  running\n" if command[1] == "buildx" else ""
        return subprocess.CompletedProcess(command, 0, output, "")

    monkeypatch.setattr(subprocess, "run", run)
    report = offline_suite.Suite(tmp_path / "suite").run()
    assert report["error"] == "builder_running_no_changes_made"
    assert calls[-1] == ["docker", "buildx", "inspect", "eval-stand-compose"]


@pytest.mark.parametrize("fault", ["mounted-infra", "cleanup", None])
def test_suite_switches_recording_after_infra_and_always_attempts_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str | None
) -> None:
    calls: list[tuple[list[str], str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        calls.append((command, kwargs["env"]["MOCK_SCRIPT_PATH"]))
        failed = (
            fault == "mounted-infra"
            and "tests.infra.mounted_probe" in command
            or fault == "cleanup"
            and "scripts.shutdown" in command
        )
        return subprocess.CompletedProcess(command, int(failed), "", "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(offline_suite.Suite, "prerequisites", lambda self: None)
    output = tmp_path / "suite"
    report = offline_suite.Suite(output).run()

    assert report["passed"] is (fault is None)
    assert report["groups"] == {
        "unit-ui": True,
        "mounted-infra": fault != "mounted-infra",
        "smoke-baf": None if fault == "mounted-infra" else True,
    }
    assert report["cleanup"]["status"] == (
        "failed" if fault == "cleanup" else "success"
    )
    assert json.loads((output / "summary.json").read_text()) == report
    assert [(cmd[-1], script) for cmd, script in calls if "up" in cmd] == (
        [("180", offline_suite.INFRA_RECORDING)]
        + (
            []
            if fault == "mounted-infra"
            else [("mock-provider", offline_suite.SMOKE_RECORDING)]
        )
    )
    assert sum("scripts.shutdown" in command for command, _ in calls) == 1


def test_unremoved_workspace_plugin_fails_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(offline_suite.Suite, "prerequisites", lambda self: None)
    monkeypatch.setattr(
        offline_suite.Suite, "resources", lambda self, stage: {"workspace_drivers": 1}
    )
    report = offline_suite.Suite(tmp_path / "suite", "smoke").run()
    assert report["groups"] == {"smoke-baf": True}
    assert report["passed"] is False
    assert report["cleanup"] == {
        "status": "failed",
        "resources": {"workspace_drivers": 1},
    }


def test_suite_is_local_and_never_passes_live_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        offline_suite,
        "local_settings",
        lambda: {"GATEWAY_PORT": "8087", "GATEWAY_URL": "https://unrelated.example"},
    )
    monkeypatch.setenv("MODEL_API_KEY", "fixture-live-model-key")
    monkeypatch.setenv("CLIENT_TOKEN", "fixture-live-client-token")
    suite = offline_suite.Suite(tmp_path / "suite")
    assert suite.env["GATEWAY_URL"] == "http://127.0.0.1:8087"
    assert suite.env["CLIENT_TOKEN"].startswith("ci-canary-")
    assert "MODEL_API_KEY" not in suite.env
    assert suite.env["COMPOSE_ENV_FILES"] == "/dev/null"

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(command, 1, "", suite.env["CLIENT_TOKEN"])

    monkeypatch.setattr(subprocess, "run", run)
    suite.command("optional", ["docker", "inspect", "missing"], required=False)
    assert suite.steps[0]["required"] is False
    assert "[REDACTED]" in Path(suite.steps[0]["log"]).read_text()


def test_offline_suite_rejects_repurposed_live_profile(tmp_path: Path) -> None:
    profiles = json.loads(Path("config/profiles.json").read_text())
    profiles["mock"]["endpoint"] = "https://example.test/responses"
    profiles["mock"]["auth"] = "api_key"
    path = tmp_path / "profiles.json"
    path.write_text(json.dumps(profiles))
    with pytest.raises(offline_suite.SuiteFailure, match="no_live_calls"):
        offline_suite.verify_offline_profiles(path)

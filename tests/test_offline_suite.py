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


def test_slow_preflight_can_finish_before_stack_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "suite"
    monkeypatch.setenv("MOUNTED_SESSION_SLOTS", "4")
    monkeypatch.setenv("SANDBOX_NANO_CPUS", "500000000")

    def run(
        command: list[str], *, timeout: int, env: dict[str, str], **_kwargs: object
    ) -> subprocess.CompletedProcess:
        assert env["MOUNTED_SESSION_SLOTS"] == "2"
        assert env["SANDBOX_NANO_CPUS"] == "120000000"
        if "scripts.preflight" in command:
            elapsed = 270
            if timeout < elapsed:
                raise subprocess.TimeoutExpired(command, timeout)
            (output / "preflight.json").write_text('{"cgroup_version": "2"}')
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)
    report = offline_suite.Suite(output, "infra").run()

    assert report["passed"] is True
    assert report["groups"] == {"mounted-infra": True}


@pytest.mark.parametrize("fault", ["mounted-infra", "smoke-baf", "cleanup", None])
def test_suite_switches_recording_after_infra_and_always_attempts_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str | None
) -> None:
    calls: list[tuple[list[str], str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        recording = kwargs["env"]["MOCK_SCRIPT_PATH"]
        calls.append((command, recording))
        failed = (
            (fault == "mounted-infra" and "tests.infra.mounted_probe" in command)
            or (fault == "smoke-baf" and "baf.runner" in command)
            or (fault == "cleanup" and "down" in command)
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
        "smoke-baf": None if fault == "mounted-infra" else fault != "smoke-baf",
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
            else [("gateway", offline_suite.SMOKE_RECORDING)]
        )
    )
    expected_stacks = {
        offline_suite.INFRA_RECORDING: offline_suite.FILES,
        offline_suite.SMOKE_RECORDING: offline_suite.BAF_FILES,
    }
    for command, script in calls:
        if "up" not in command:
            continue
        assert command[: command.index("up")] == offline_suite.compose(
            expected_stacks[script]
        )
        assert command[command.index("up") + 1 :][:3] == [
            "--no-build",
            "--pull",
            "never",
        ]
        if script == offline_suite.SMOKE_RECORDING:
            assert command[-4:] == [
                "--no-deps",
                "--force-recreate",
                "mock-provider",
                "gateway",
            ]
    shutdown = [command for command, _ in calls if "down" in command]
    first_stack = (
        offline_suite.FILES if fault == "mounted-infra" else offline_suite.BAF_FILES
    )
    assert shutdown == [[*offline_suite.compose(first_stack), "down", "-v"]]


@pytest.mark.parametrize(
    "group,evaluation", [("all", False), ("infra", False), ("smoke", True)]
)
def test_evaluator_overlay_is_opt_in_for_initial_stack(
    tmp_path: Path, group: str, evaluation: bool
) -> None:
    files = offline_suite.Suite(tmp_path / "suite", group).files
    assert ("docker/compose.baf.yml" in files) is evaluation


def test_unremoved_workspace_driver_fails_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = "offline-probe"
    monkeypatch.setenv("PROJECT_ID", project)
    prefix = offline_suite.workspace_driver_prefix(project)
    driver = f"{prefix}{'a' * 32}:local\n"

    def run(command: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        output = driver if command[1:3] == ["plugin", "ls"] else ""
        return subprocess.CompletedProcess(command, 0, output, "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(offline_suite.Suite, "prerequisites", lambda self: None)
    report = offline_suite.Suite(tmp_path / "suite", "smoke").run()
    assert report["groups"] == {"smoke-baf": True}
    assert report["passed"] is False
    assert report["cleanup"]["status"] == "failed"
    assert report["cleanup"]["resources"]["workspace_drivers"] == 1


def test_suite_is_local_and_never_passes_live_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        offline_suite,
        "local_settings",
        lambda: {
            "COMPOSE_PROJECT_NAME": "real-stack",
            "DOCKER_PLATFORM": "linux/arm64",
            "PROJECT_ID": "real-stack",
            "GATEWAY_PORT": "8087",
            "GATEWAY_URL": "https://unrelated.example",
        },
    )
    monkeypatch.delenv("COMPOSE_PROJECT_NAME", raising=False)
    monkeypatch.delenv("PROJECT_ID", raising=False)
    monkeypatch.setenv("COMPOSE_FILE", "docker/compose.live.yml")
    monkeypatch.setenv("DOCKER_PLATFORM", "linux/amd64")
    monkeypatch.setenv("MODEL_API_KEY", "fixture-live-model-key")
    monkeypatch.setenv("OPENAI_API_KEY", "fixture-openai-key")
    monkeypatch.setenv("OPENROUTER_API_KEY", "fixture-openrouter-key")
    monkeypatch.setenv("CLIENT_TOKEN", "fixture-live-client-token")
    suite = offline_suite.Suite(tmp_path / "suite")
    assert suite.env["GATEWAY_URL"] == "http://127.0.0.1:8087"
    assert suite.env["CLIENT_TOKEN"].startswith("ci-canary-")
    assert (
        suite.env["COMPOSE_PROJECT_NAME"]
        == suite.env["PROJECT_ID"]
        == "eval-stand-test"
    )
    assert "COMPOSE_FILE" not in suite.env
    assert "MODEL_API_KEY" not in suite.env
    assert "OPENAI_API_KEY" not in suite.env
    assert "OPENROUTER_API_KEY" not in suite.env
    assert suite.env["DOCKER_PLATFORM"] == "linux/amd64"
    assert suite.env["COMPOSE_ENV_FILES"] == "/dev/null"

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(command, 1, "", suite.env["CLIENT_TOKEN"])

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(offline_suite.SuiteFailure, match="inspect-image"):
        suite.command("inspect-image", ["docker", "inspect", "missing"])
    assert suite.steps[0]["required"] is True
    assert "[REDACTED]" in Path(suite.steps[0]["log"]).read_text()


def test_offline_suite_rejects_repurposed_live_profile(tmp_path: Path) -> None:
    profiles = json.loads(Path("config/profiles.json").read_text())
    profiles["mock"]["endpoint"] = "https://example.test/responses"
    profiles["mock"]["auth"] = "api_key"
    path = tmp_path / "profiles.json"
    path.write_text(json.dumps(profiles))
    with pytest.raises(offline_suite.SuiteFailure, match="no_live_calls"):
        offline_suite.verify_offline_profile(path)

import subprocess
import sys

import pytest

from scripts.shutdown import main


def test_down_removes_orphans_from_selected_compose_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        assert "env" not in kwargs
        return subprocess.CompletedProcess(command, 0, "sandbox-manager\n")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(sys, "argv", ["shutdown"])

    assert main() == 0
    assert calls == [
        ["docker", "compose", "stop"],
        [
            "docker",
            "compose",
            "run",
            "--rm",
            "--no-deps",
            "--pull",
            "never",
            "sandbox-manager",
            "python",
            "-m",
            "services.sandbox_manager.cleanup",
        ],
        ["docker", "compose", "down", "--volumes", "--remove-orphans"],
    ]


def test_explicit_compose_files_clean_a_stopped_manager(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    def run(command: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, "gateway\n")

    files = ["-f", "docker-compose.yml", "-f", "docker/mock stack.yml"]
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(
        sys,
        "argv",
        ["shutdown", "--compose-file", files[1], "--compose-file", files[3]],
    )
    monkeypatch.setenv("COMPOSE_FILE", "docker/compose.live.yml")

    assert main() == 0
    compose = ["docker", "compose", *files]
    assert calls == [
        [*compose, "stop"],
        [
            *compose,
            "run",
            "--rm",
            "--no-deps",
            "--pull",
            "never",
            "sandbox-manager",
            "python",
            "-m",
            "services.sandbox_manager.cleanup",
        ],
        [*compose, "down", "--volumes", "--remove-orphans"],
    ]


@pytest.mark.parametrize("failure", ["stop", "cleanup", "timeout"])
def test_down_requires_confirmed_cleanup(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    operations: list[str] = []

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        operation = command[2]
        operations.append(operation)
        if operation == "stop":
            if failure == "stop":
                raise subprocess.CalledProcessError(1, command)
            return subprocess.CompletedProcess(command, 0)
        if failure == "timeout":
            raise subprocess.TimeoutExpired(command, 110)
        return subprocess.CompletedProcess(command, 1)

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(sys, "argv", ["shutdown"])

    assert main() == 2
    assert operations == (["stop"] if failure == "stop" else ["stop", "run"])

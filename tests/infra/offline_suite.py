"""Запустить выбранные проверки на подготовленных образах и сохранить сводку."""

import argparse
import hashlib
import json
import os
import platform
import secrets
import signal
import subprocess
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

from scripts.env_file import assignments
from services.sandbox_manager.config import OWNER, PREFIX

FILES = (
    "docker-compose.yml",
    "docker/compose.mock.yml",
)
COMPOSE = ["docker", "compose", *(part for file in FILES for part in ("-f", file))]
TOKENS = (
    "CLIENT_TOKEN",
    "MANAGER_TOKEN",
    "HARNESS_TOKEN",
    "PROXY_TOKEN",
    "BROKER_TOKEN",
)
INFRA_RECORDING = "/mock-scripts/mounted-playlist.json"
SMOKE_RECORDING = "/mock-scripts/baf-smoke/playlist.json"
GROUPS = {
    "all": ("unit-ui", "mounted-infra", "smoke-baf"),
    "infra": ("mounted-infra",),
    "smoke": ("smoke-baf",),
}


class SuiteFailure(RuntimeError):
    pass


def workspace_driver_prefix(project: str) -> str:
    return f"eval-workspace-{hashlib.sha256(project.encode()).hexdigest()[:16]}-"


def local_settings(path: Path = Path(".env")) -> dict[str, str]:
    return {
        **(assignments(path.read_text().splitlines()) if path.exists() else {}),
        **os.environ,
    }


def verify_offline_profiles(path: Path = Path("config/profiles.json")) -> None:
    profiles = json.loads(path.read_text())
    for name, model, host in (
        ("mock", "mock-codex", "mock-provider"),
        ("mock-alt", "mock-codex-alt", "mock-provider-alt"),
    ):
        profile = profiles.get(name, {})
        if (
            profile.get("auth") != "none"
            or profile.get("protocol") != "responses"
            or profile.get("model") != model
            or profile.get("endpoint") != f"http://{host}:8090"
            or profile.get("budget_mechanism") != "mock-utf8-quarter-v1"
        ):
            raise SuiteFailure("offline_profiles_required_no_live_calls")


class Suite:
    def __init__(self, output: Path, group: str = "all") -> None:
        self.output = output.resolve()
        self.output.mkdir(parents=True, exist_ok=False)
        self.planned = GROUPS[group]
        settings = local_settings()
        architecture = (
            "arm64" if platform.machine() in {"arm64", "aarch64"} else "amd64"
        )
        docker_platform = settings.get("DOCKER_PLATFORM", f"linux/{architecture}")
        compose_project = os.environ.get("COMPOSE_PROJECT_NAME", "eval-stand-ci")
        self.tokens = {
            name: "ci-canary-" + secrets.token_urlsafe(32) for name in TOKENS
        }
        self.env = {
            **os.environ,
            **{
                key: settings[key]
                for key in (
                    "WORKSPACE_SSH_PORT",
                    "DOCKER_SOCKET",
                    "LOCAL_UID",
                    "LOCAL_GID",
                )
                if key in settings
            },
            **self.tokens,
            "COMPOSE_PROJECT_NAME": compose_project,
            "PROJECT_ID": os.environ.get("PROJECT_ID", compose_project),
            "GATEWAY_PORT": settings.get("GATEWAY_PORT", "8080"),
            "DOCKER_PLATFORM": docker_platform,
            "DOCKER_DEFAULT_PLATFORM": docker_platform,
            "COMPOSE_DISABLE_ENV_FILE": "1",
            "COMPOSE_ENV_FILES": "/dev/null",
            "COMPOSE_PROFILES": "",
            "COMPOSE_PARALLEL_LIMIT": "1",
            # prerequisites() проверяет одну общую vCPU Docker до запуска стека.
            "MOCK_PROVIDER_CPUS": "1",
            "MOCK_SCRIPT_PATH": (
                INFRA_RECORDING if "mounted-infra" in self.planned else SMOKE_RECORDING
            ),
        }
        for key in ("COMPOSE_FILE", "MODEL_API_KEY", "MODEL_ID", "MODEL_ENDPOINT"):
            self.env.pop(key, None)
        self.env["GATEWAY_URL"] = f"http://127.0.0.1:{self.env['GATEWAY_PORT']}"
        self.steps: list[dict] = []
        self.started = False

    def redact(self, value: str) -> str:
        for secret in self.tokens.values():
            value = value.replace(secret, "[REDACTED]")
        return value

    def command(
        self,
        name: str,
        command: list[str],
        *,
        timeout: int = 300,
        required: bool = True,
    ) -> subprocess.CompletedProcess:
        try:
            result = subprocess.run(
                command, capture_output=True, text=True, timeout=timeout, env=self.env
            )
        except subprocess.TimeoutExpired:
            result = subprocess.CompletedProcess(command, 124, "", "command_timeout")
        except OSError as error:
            result = subprocess.CompletedProcess(command, 127, "", type(error).__name__)
        log = self.output / f"{len(self.steps):02d}-{name}.log"
        log.write_text(
            self.redact(result.stdout + "\n" + result.stderr), encoding="utf-8"
        )
        self.steps.append(
            {
                "name": name,
                "returncode": result.returncode,
                "log": str(log),
                "passed": result.returncode == 0,
                "required": required,
            }
        )
        if result.returncode and required:
            raise SuiteFailure(name)
        return result

    def resources(self, stage: str) -> dict[str, int]:
        compose = [
            "--filter",
            f"label=com.docker.compose.project={self.env['COMPOSE_PROJECT_NAME']}",
        ]
        owned = [
            "--filter",
            f"label={PREFIX}.owner={OWNER}",
            "--filter",
            f"label={PREFIX}.project={self.env['PROJECT_ID']}",
        ]
        queries = {
            "compose_containers": ["ps", "-aq", *compose],
            "compose_volumes": ["volume", "ls", "-q", *compose],
            "compose_networks": ["network", "ls", "-q", *compose],
            "runtime_containers": ["ps", "-aq", *owned],
            "runtime_volumes": ["volume", "ls", "-q", *owned],
        }
        counts = {
            kind: len(
                self.command(
                    f"{stage}-{kind}", ["docker", *query], timeout=15
                ).stdout.splitlines()
            )
            for kind, query in queries.items()
        }
        drivers = self.command(
            f"{stage}-workspace-drivers",
            ["docker", "plugin", "ls", "--format", "{{.Name}}"],
            timeout=15,
        )
        prefix = workspace_driver_prefix(self.env["PROJECT_ID"])
        counts["workspace_drivers"] = sum(
            name.startswith(prefix) for name in drivers.stdout.splitlines()
        )
        return counts

    def prerequisites(self) -> None:
        verify_offline_profiles()
        if any(self.resources("before").values()):
            raise SuiteFailure("existing_project_resources")
        builder = self.command(
            "builder-state",
            ["docker", "buildx", "inspect", "eval-stand-compose"],
            required=False,
            timeout=15,
        )
        if "Status: running" in (
            " ".join(line.split()) for line in builder.stdout.splitlines()
        ):
            raise SuiteFailure("builder_running_no_changes_made")
        self.command(
            "preflight",
            [
                sys.executable,
                "-m",
                "scripts.preflight",
                "--output",
                str(self.output / "preflight.json"),
            ],
            # Последовательные проверки Docker и диска плюс обход файлов на хосте.
            timeout=360,
        )
        info = json.loads((self.output / "preflight.json").read_text())
        if str(info["cgroup_version"]) != "2":
            raise SuiteFailure("cgroup_v2_required")
        images = self.command("images", COMPOSE + ["config", "--images"], timeout=30)
        self.command(
            "inspect-images",
            [
                "docker",
                "image",
                "inspect",
                "--format",
                "{{.Id}}",
                *sorted(set(images.stdout.splitlines())),
            ],
            timeout=30,
        )

    def up(self, *service: str) -> None:
        self.started = True
        self.command(
            "select-recording" if service else "up",
            [
                *COMPOSE,
                "up",
                "--no-build",
                "--pull",
                "never",
                "-d",
                "--wait",
                "--wait-timeout",
                "180",
                *service,
            ],
            timeout=210,
        )

    def run(self) -> dict:
        error = None
        cleanup = {"status": "not_started"}
        try:
            self.prerequisites()
            if "unit-ui" in self.planned:
                self.command(
                    "unit-ui", [sys.executable, "-m", "pytest", "--tb=short", "-q"]
                )
            self.up()
            if "mounted-infra" in self.planned:
                self.command(
                    "mounted-infra",
                    [
                        sys.executable,
                        "-m",
                        "tests.infra.mounted_probe",
                        "--gateway",
                        self.env["GATEWAY_URL"],
                        "--project",
                        self.env["PROJECT_ID"],
                        "--output",
                        str(self.output / "mounted.json"),
                    ],
                    timeout=1100,
                )
            if "smoke-baf" in self.planned:
                if self.env["MOCK_SCRIPT_PATH"] != SMOKE_RECORDING:
                    self.env["MOCK_SCRIPT_PATH"] = SMOKE_RECORDING
                    self.up("--no-deps", "--force-recreate", "mock-provider")
                self.command(
                    "smoke-baf",
                    [
                        sys.executable,
                        "-m",
                        "baf.runner",
                        "--smoke",
                        "--dataset",
                        "baf/smoke.yaml",
                        "--profile",
                        "mock",
                        "--results",
                        str(self.output / "smoke"),
                    ],
                    timeout=1100,
                )
        except KeyboardInterrupt:
            error = "interrupted"
        except (
            SuiteFailure,
            OSError,
            ValueError,
            subprocess.SubprocessError,
        ) as failure:
            error = (
                str(failure)
                if isinstance(failure, SuiteFailure)
                else type(failure).__name__
            )
        finally:
            if self.started:
                cleanup = self.down()
        executed = {step["name"]: step["passed"] for step in self.steps}
        report = {
            "version": "v1",
            "suite": "offline-mounted",
            "passed": (
                error is None
                and cleanup["status"] == "success"
                and all(executed.get(name) is True for name in self.planned)
            ),
            "error": error,
            "groups": {name: executed.get(name) for name in self.planned},
            "cleanup": cleanup,
            "steps": self.steps,
        }
        (self.output / "summary.json").write_text(
            self.redact(json.dumps(report, ensure_ascii=False, indent=2)) + "\n",
            encoding="utf-8",
        )
        return report

    def down(self) -> dict:
        cleanup = {"status": "failed"}
        try:
            self.command(
                "down",
                [
                    sys.executable,
                    "-m",
                    "scripts.shutdown",
                    "--down",
                    *(part for file in FILES for part in ("--compose-file", file)),
                ],
                timeout=600,
            )
            remaining = self.resources("after")
            cleanup["resources"] = remaining
            if not any(remaining.values()):
                cleanup["status"] = "success"
        except (SuiteFailure, KeyboardInterrupt, OSError, ValueError) as failure:
            cleanup["error"] = (
                str(failure)
                if isinstance(failure, SuiteFailure)
                else type(failure).__name__
            )
        return cleanup


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--group", choices=tuple(GROUPS), default="all")
    args = parser.parse_args()
    output = args.output or Path("results") / (
        "offline-suite-"
        + datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        + "-"
        + uuid.uuid4().hex[:6]
    )

    def interrupted(signum: int, frame: object) -> None:
        raise KeyboardInterrupt("terminated")

    previous = signal.signal(signal.SIGTERM, interrupted)
    try:
        report = Suite(output, args.group).run()
    finally:
        signal.signal(signal.SIGTERM, previous)
    print(f"Сводка: {(output / 'summary.json').resolve()}")
    if not report["passed"]:
        print(
            f"Ошибка: {report['error'] or report['cleanup']['status']}", file=sys.stderr
        )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

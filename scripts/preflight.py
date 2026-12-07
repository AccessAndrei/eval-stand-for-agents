"""Измерить ресурсы локального Docker и хоста перед сборкой или прогоном."""

import argparse
import json
import os
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from scripts.build_codex import COMMIT, IMAGE, VERSION
from scripts.env_file import assignments
from services.common.storage import atomic_json
from services.sandbox_manager.capacity import DOCKER_MIN_FREE_BYTES

PROBE_BASE = (
    "python:3.13.2-slim-bookworm@"
    "sha256:6b3223eb4d93718828223966ad316909c39813dee3ee9395204940500792b740"
)


def require_local_engine() -> None:
    endpoint = subprocess.run(
        ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
        capture_output=True,
        timeout=15,
        check=True,
        text=True,
    ).stdout.strip()
    if (
        not endpoint.startswith("unix:///")
        or not Path(endpoint.removeprefix("unix://")).is_socket()
    ):
        raise ValueError("Docker должен использовать локальный Unix-сокет")


def engine_filesystems(*, before_build: bool) -> dict[str, dict[str, int]]:
    reply = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--cpus",
            "0.05",
            "--memory",
            "32000000",
            "--memory-swap",
            "32000000",
            "--pids-limit",
            "8",
            "--log-driver",
            "none",
            "--mount",
            "type=volume,dst=/docker-state,volume-nocopy,readonly",
            "--entrypoint",
            "/usr/bin/stat",
            "--pull=missing" if before_build else "--pull=never",
            PROBE_BASE if before_build else IMAGE,
            "--file-system",
            "--format",
            "%S %b %f %a",
            "/",
            "/docker-state",
        ],
        capture_output=True,
        timeout=120,
        check=True,
        text=True,
    )
    lines = reply.stdout.splitlines()
    if len(lines) != 2:
        raise ValueError("Не подтверждены файловые системы Docker")
    result = {}
    for path, line in zip(("/", "/docker-state"), lines, strict=True):
        block, total, free, available = map(int, line.split())
        result[path] = {
            "total_bytes": block * total,
            "used_bytes": block * (total - free),
            "free_bytes": block * available,
        }
    return result


def storage_report(*, before_build: bool) -> dict:
    checkout = Path.cwd()
    dotenv = checkout / ".env"
    settings = assignments(dotenv.read_text().splitlines()) if dotenv.is_file() else {}
    results = Path(
        os.environ.get("RESULTS_PATH", settings.get("RESULTS_PATH", "results"))
    )
    minimum = int(
        os.environ.get(
            "DOCKER_MIN_FREE_BYTES",
            settings.get("DOCKER_MIN_FREE_BYTES", str(DOCKER_MIN_FREE_BYTES)),
        )
    )
    if minimum < 0:
        raise ValueError("Неверный порог свободного места")
    filesystems = engine_filesystems(before_build=before_build)
    host_checkout = shutil.disk_usage(checkout).free
    host_results = shutil.disk_usage(
        results if results.exists() else results.parent
    ).free
    report = {
        "phase": "build" if before_build else "runtime",
        "minimum_free_bytes": minimum,
        "host_checkout_free_bytes": host_checkout,
        "host_results_free_bytes": host_results,
        "docker_filesystems": filesystems,
    }
    docker_free = [filesystem["free_bytes"] for filesystem in filesystems.values()]
    least_free = min(host_checkout, host_results, *docker_free)
    ready = least_free > 0 and least_free >= minimum
    report.update(
        status="space_available" if ready else "storage_budget_exceeded",
        ready=ready,
    )
    return report


def inspect(*, before_build: bool = False) -> dict:
    require_local_engine()
    reply = subprocess.run(
        ["docker", "info", "--format", "{{json .}}"],
        capture_output=True,
        timeout=15,
        check=True,
    )
    info = json.loads(reply.stdout)
    required_limits = all(
        info.get(key) for key in ("MemoryLimit", "SwapLimit", "CpuCfsQuota")
    )
    image_reply = subprocess.run(
        ["docker", "image", "inspect", IMAGE],
        capture_output=True,
        timeout=15,
        check=False,
    )
    source_ready = False
    if image_reply.returncode == 0:
        images = json.loads(image_reply.stdout)
        labels = images[0].get("Config", {}).get("Labels", {})
        source_ready = (
            labels.get("org.opencontainers.image.revision") == COMMIT
            and labels.get("org.eval-stand.codex-origin") == "source_build"
            and labels.get("org.eval-stand.codex-version") == VERSION
        )
    storage = (
        storage_report(before_build=before_build)
        if before_build or source_ready
        else None
    )
    report = {
        "checked_at": datetime.now(UTC).isoformat(),
        "architecture": info["Architecture"],
        "docker_version": info["ServerVersion"],
        "operating_system": info["OperatingSystem"],
        "ram_available_bytes": info["MemTotal"],
        "storage_driver": info["Driver"],
        "cgroup_version": info.get("CgroupVersion"),
        "source_commit": COMMIT,
        "rust_toolchain": "1.95.0",
        "source_build": "image_available" if source_ready else "image_missing",
        "engine_supports_limits": required_limits,
        "ready": required_limits and storage is not None and storage["ready"],
    }
    if storage is not None:
        report["storage"] = storage
    return report


def _failure_context(error: Exception) -> str:
    stages = {
        require_local_engine.__code__: "контекст Docker",
        engine_filesystems.__code__: "файловые системы Docker",
        storage_report.__code__: "ресурсы хоста",
        inspect.__code__: "сведения Docker",
    }
    stage = "неизвестен"
    current = error.__traceback__
    while current is not None:
        stage = stages.get(current.tb_frame.f_code, stage)
        current = current.tb_next

    detail = type(error).__name__
    if (
        isinstance(error, subprocess.CalledProcessError)
        and type(error.returncode) is int
    ):
        detail += f", код возврата {error.returncode}"
    elif isinstance(error, OSError) and type(error.errno) is int:
        detail += f", errno {error.errno}"
    return f"этап: {stage}; {detail}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--before-build",
        action="store_true",
        help="Проверить ресурсы перед сборкой образа Codex через Compose",
    )
    args = parser.parse_args()
    try:
        report = inspect(before_build=args.before_build)
    except (
        OSError,
        subprocess.SubprocessError,
        ValueError,
        KeyError,
    ) as error:
        print(
            f"Не удалось подтвердить ресурсы Docker и хоста: {_failure_context(error)}"
        )
        return 2
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        if args.output.exists():
            print("Файл предыдущего preflight уже существует")
            return 2
        atomic_json(args.output, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["ready"] else 2


if __name__ == "__main__":
    raise SystemExit(main())

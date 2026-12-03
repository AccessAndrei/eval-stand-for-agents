"""Замеры файловых операций и сандбокса на запущенном стенде."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import platform
import re
import secrets
import subprocess
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from time import perf_counter_ns
from typing import Any

from client.session import ClientError, MountedClient
from scripts import runtime_bench_worker as worker
from scripts.configure_local import assignments
from services.common.storage import atomic_json
from services.sandbox_manager.config import AGENT_UID, OWNER, PREFIX, PYTHON

WORKER_SOURCE = Path(worker.__file__).read_bytes()


class BenchmarkError(RuntimeError):
    pass


def docker(*args: str, source: bytes | None = None, timeout: int = 30) -> str:
    reply = subprocess.run(
        ["docker", *args],
        input=source,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    if reply.returncode:
        last_line = reply.stderr.decode(errors="replace").strip().splitlines()[-1:]
        if last_line and re.fullmatch(r"bench: [a-zA-Z_]+", last_line[0]):
            raise BenchmarkError(last_line[0])
        raise BenchmarkError(f"docker_{args[0]}_failed")
    return reply.stdout.decode().strip()


async def run_worker(*args: str, timeout: int) -> Any:
    result = await asyncio.to_thread(
        docker, "exec", "-i", *args, source=WORKER_SOURCE, timeout=timeout
    )
    return json.loads(result)


def filtered(*labels: str) -> list[str]:
    return [part for label in labels for part in ("--filter", f"label={label}")]


def resources(project: str, session: str | None = None) -> tuple[list[str], list[str]]:
    labels = [f"{PREFIX}.owner={OWNER}", f"{PREFIX}.project={project}"]
    if session is not None:
        labels.append(f"{PREFIX}.run={session}")
    filters = filtered(*labels)
    containers = docker("ps", "-aq", "--no-trunc", *filters).splitlines()
    volumes = docker("volume", "ls", "-q", *filters).splitlines()
    return containers, volumes


def service_id(project: str, service: str) -> str:
    matches = docker(
        "ps",
        "-q",
        "--no-trunc",
        *filtered(
            f"com.docker.compose.project={project}",
            f"com.docker.compose.service={service}",
        ),
    ).splitlines()
    if len(matches) != 1:
        raise BenchmarkError(f"compose_service_not_found_{service}")
    return matches[0]


def summary(values: list[int], unit: str, divisor: int) -> dict[str, Any]:
    """p95 вычисляется методом ближайшего ранга без интерполяции."""
    rank = math.ceil(0.95 * len(values))
    return {
        "unit": unit,
        "n": len(values),
        "median": median(values) / divisor,
        "p95": sorted(values)[rank - 1] / divisor,
    }


def summarize(benchmark: str, samples: list[dict[str, int]]) -> dict[str, Any]:
    if benchmark == "fs":
        metrics = {f"{name}_ns": ("ms", 10**6) for name in worker.FS_METRICS}
    else:
        metrics = {
            "cold_start_ns": ("ms", 10**6),
            "exec_ns": ("ms", 10**6),
            "sandbox_cgroup_bytes": ("MiB", 2**20),
            "engine_increment_bytes": ("MiB", 2**20),
        }
    return {
        field.rsplit("_", 1)[0]: summary(
            [sample[field] for sample in samples], unit, divisor
        )
        for field, (unit, divisor) in metrics.items()
    }


@asynccontextmanager
async def mounted(
    client: MountedClient, root: Path, project: str
) -> AsyncIterator[tuple[str, str, int]]:
    session = client.session(root, profile="mock", mode="rw")
    try:
        started = perf_counter_ns()
        snapshot = await session.mount()
        elapsed = perf_counter_ns() - started
        if snapshot["state"] != "ready" or snapshot["mode"] != "rw":
            raise BenchmarkError("rw_mount_not_ready")
        containers, volumes = await asyncio.to_thread(
            resources, project, session.session_id
        )
        if len(containers) != 1 or len(volumes) != 1:
            raise BenchmarkError("mounted_sandbox_or_workspace_not_found")
        yield session.session_id, containers[0], elapsed
    finally:
        close = await session.close()
        remaining = await asyncio.to_thread(resources, project, session.session_id)
        if not close.ok or any(remaining):
            raise BenchmarkError("mount_cleanup_unconfirmed")


async def measure_fs(
    client: MountedClient,
    root: Path,
    project: str,
    repeats: int,
    report: dict[str, Any],
) -> None:
    worker.fixture(root)
    async with mounted(client, root, project) as (_, sandbox, _):
        sshfs = await run_worker(
            "--user",
            AGENT_UID,
            sandbox,
            PYTHON,
            "-I",
            "-S",
            "-",
            "fs",
            str(repeats),
            timeout=30 + 10 * repeats,
        )
        report["sandbox_image_id"] = await asyncio.to_thread(
            docker, "inspect", "--format", "{{.Image}}", sandbox
        )
    for trial, sample in enumerate(sshfs, 1):
        if worker.write_file(root, trial).read_bytes() != worker.write_data(trial):
            raise BenchmarkError("write_not_visible_on_client")
        report["samples"].append({"repeat": trial, **sample})


async def measure_sandbox(
    client: MountedClient,
    root: Path,
    project: str,
    compose_project: str,
    repeats: int,
    report: dict[str, Any],
) -> None:
    manager = service_id(compose_project, "sandbox-manager")
    gateway = service_id(compose_project, "gateway")

    for trial in range(1, repeats + 1):
        before = await run_worker(manager, "python", "-", "memory", timeout=20)
        async with mounted(client, root, project) as (session, sandbox, cold_start):
            ready = await run_worker(
                manager, "python", "-", "memory", sandbox, timeout=20
            )
            exec_ns = await run_worker(
                gateway, "python", "-", "exec", session, timeout=120
            )
            if "sandbox_image_id" not in report:
                report["sandbox_image_id"] = await asyncio.to_thread(
                    docker, "inspect", "--format", "{{.Image}}", sandbox
                )
        report["samples"].append(
            {
                "repeat": trial,
                "cold_start_ns": cold_start,
                "exec_ns": exec_ns,
                "sandbox_cgroup_bytes": ready["sandbox_cgroup_bytes"],
                "engine_available_before_bytes": before["engine_available_bytes"],
                "engine_available_ready_bytes": ready["engine_available_bytes"],
                "engine_increment_bytes": (
                    before["engine_available_bytes"] - ready["engine_available_bytes"]
                ),
            }
        )


async def run(args: argparse.Namespace, report: dict[str, Any]) -> None:
    settings = {**assignments(args.env_file.read_text().splitlines()), **os.environ}
    project = settings.get("PROJECT_ID", "eval-stand")
    compose_project = settings.get("COMPOSE_PROJECT_NAME", "eval-stand")
    port = int(settings.get("GATEWAY_PORT", "8080"))
    client = MountedClient(
        f"http://127.0.0.1:{port}", settings.get("CLIENT_TOKEN", ""), timeout=95
    )
    if any(resources(project)):
        raise BenchmarkError("project_has_active_or_unreleased_sandboxes")
    engine = json.loads(docker("info", "--format", "{{json .}}"))
    report["environment"] = {
        "client_system": platform.system(),
        "client_architecture": platform.machine(),
        "engine_os": engine["OperatingSystem"],
        "engine_kernel": engine["KernelVersion"],
        "engine_architecture": engine["Architecture"],
        "engine_version": engine["ServerVersion"],
        "engine_cpu_count": engine["NCPU"],
        "engine_memory_bytes": engine["MemTotal"],
    }
    with tempfile.TemporaryDirectory(prefix="eval-stand-bench-") as directory:
        root = Path(directory)
        async with client:
            if args.benchmark == "fs":
                await measure_fs(
                    client, root / "workspace", project, args.repeats, report
                )
            else:
                await measure_sandbox(
                    client, root, project, compose_project, args.repeats, report
                )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("benchmark", choices=("fs", "sandbox"))
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--repeats", type=int, default=10)
    parser.add_argument("--output", type=Path, help="Новый каталог с report.json")
    args = parser.parse_args()
    if not 10 <= args.repeats <= 30:
        parser.error("Укажите от 10 до 30 повторов")
    now = datetime.now(UTC)
    output = args.output or Path("results") / (
        f"bench-{args.benchmark}-{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"
    )
    try:
        output.mkdir(parents=True, exist_ok=False)
    except OSError:
        parser.error("Не удалось создать новый каталог отчёта")
    report: dict[str, Any] = {
        "benchmark": args.benchmark,
        "started_at": now.isoformat(),
        "repeats_requested": args.repeats,
        "quantile": "nearest_rank",
        "samples": [],
        "error": None,
    }
    if args.benchmark == "fs":
        report["workload"] = {
            "tree_directories": worker.TREE_DIRS + 1,
            "small_file_count": worker.TREE_DIRS * worker.FILES_PER_DIR,
            "small_file_bytes": worker.SMALL_BYTES,
            "large_file_bytes": worker.LARGE_BYTES,
            "write_bytes": worker.WRITE_BYTES,
            "write_fsync": True,
        }
    try:
        asyncio.run(run(args, report))
        if len(report["samples"]) != args.repeats:
            raise BenchmarkError("incomplete_sample_count")
        report["summary"] = summarize(args.benchmark, report["samples"])
    except KeyboardInterrupt:
        report["error"] = "interrupted"
    except (BenchmarkError, ClientError) as error:
        report["error"] = str(error)
    except (
        ValueError,
        OSError,
        subprocess.SubprocessError,
        KeyError,
        RuntimeError,
    ) as error:
        report["error"] = type(error).__name__
    report["passed"] = report["error"] is None
    atomic_json(output / "report.json", report)
    print(output / "report.json")
    if report["error"]:
        print(f"Замер не завершён ({report['error']})")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

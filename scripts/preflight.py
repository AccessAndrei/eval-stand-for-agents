"""Измерить ресурсы локального Docker и хоста перед сборкой или прогоном."""

import argparse
import http.client
import json
import os
import shutil
import socket
import stat
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from scripts.build_codex import COMMIT, IMAGE, VERSION
from scripts.configure_local import assignments
from services.common.storage import atomic_json
from services.sandbox_manager.capacity import DOCKER_MIN_FREE_BYTES

PROJECT_BUILDER = "eval-stand-compose"
DOCKER_DESKTOP_DISK = Path(
    "Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw"
)
PROBE_BASE = (
    "python:3.13.2-slim-bookworm@"
    "sha256:6b3223eb4d93718828223966ad316909c39813dee3ee9395204940500792b740"
)


class DockerConnection(http.client.HTTPConnection):
    def __init__(self, endpoint: str) -> None:
        super().__init__("localhost", timeout=120)
        self.endpoint = endpoint

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.endpoint)


def engine_usage() -> dict:
    endpoint = (
        os.environ.get("DOCKER_HOST") if not os.environ.get("DOCKER_CONTEXT") else None
    )
    if not endpoint:
        endpoint = subprocess.run(
            ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
            capture_output=True,
            timeout=15,
            check=True,
            text=True,
        ).stdout.strip()
    if not endpoint.startswith("unix:///"):
        raise ValueError("Для сверки места Docker должен быть локальным")
    connection = DockerConnection(endpoint.removeprefix("unix://"))
    try:
        connection.request(
            "GET", "/v1.52/system/df?type=image&type=volume&type=build-cache&verbose=1"
        )
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError("Docker не подтвердил расход диска")
        maximum = 16_000_000
        data = response.read(maximum + 1)
        if len(data) > maximum:
            raise ValueError("Сводка Docker превышает предел")
        return json.loads(data)
    finally:
        connection.close()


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


def host_usage(checkout: Path, results: Path) -> int:
    seen: set[tuple[int, int]] = set()
    used = 0
    checkout, results = checkout.resolve(), results.resolve()
    roots = [checkout] if results.is_relative_to(checkout) else [checkout, results]
    for root in roots:
        for directory, _, files in os.walk(root):
            for name in files:
                info = (Path(directory) / name).lstat()
                inode = (info.st_dev, info.st_ino)
                if stat.S_ISREG(info.st_mode) and inode not in seen:
                    used += info.st_blocks * 512
                    seen.add(inode)
    return used


def storage_report(
    info: dict,
    *,
    before_build: bool,
    builder: str = PROJECT_BUILDER,
    desktop_disk_image: Path | None = None,
) -> dict:
    checkout = Path.cwd()
    dotenv = checkout / ".env"
    settings = assignments(dotenv.read_text().splitlines()) if dotenv.is_file() else {}
    project = os.environ.get(
        "COMPOSE_PROJECT_NAME", settings.get("COMPOSE_PROJECT_NAME", "eval-stand")
    )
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
    usage = engine_usage()
    images = usage["ImageUsage"]
    volumes = usage["VolumeUsage"]
    images_for_project = []
    for image in images.get("Items") or []:
        tags = sorted(
            tag
            for tag in image.get("RepoTags") or []
            if tag.startswith(f"{project}-")
            or tag in (IMAGE, f"eval-stand-sandbox:{VERSION}")
        )
        labels = image.get("Labels") or {}
        if tags or labels.get("com.docker.compose.project") == project:
            images_for_project.append(
                {"id": image["Id"], "tags": tags, "bytes_with_shared": image["Size"]}
            )
    state = {}
    cache = {}
    for volume in volumes.get("Items") or []:
        name = volume["Name"]
        node = name.removeprefix(f"buildx_buildkit_{builder}").removesuffix("_state")
        if name == f"buildx_buildkit_{builder}{node}_state" and node.isdigit():
            cache[name] = volume["UsageData"]["Size"]
        elif (volume.get("Labels") or {}).get("com.docker.compose.project") == project:
            state[name] = volume["UsageData"]["Size"]
    if min([*cache.values(), *state.values(), 0]) < 0:
        raise ValueError("Размер локальных томов проекта неизвестен")
    host_checkout = shutil.disk_usage(checkout).free
    host_results = shutil.disk_usage(
        results if results.exists() else results.parent
    ).free
    report = {
        "phase": "build" if before_build else "runtime",
        "minimum_free_bytes": minimum,
        "buildkit_builder": builder,
        "host_checkout_free_bytes": host_checkout,
        "host_results_free_bytes": host_results,
        "host_project_allocated_bytes": host_usage(checkout, results),
        "docker_filesystems": filesystems,
        "engine_images_deduplicated_bytes": images["TotalSize"],
        "project_images": sorted(images_for_project, key=lambda image: image["id"]),
        "project_buildkit_volume_bytes": cache,
        "project_state_volume_bytes": state,
        "engine_default_build_cache_bytes": usage["BuildCacheUsage"]["TotalSize"],
    }
    docker_free = [filesystem["free_bytes"] for filesystem in filesystems.values()]
    if info["OperatingSystem"] == "Docker Desktop":
        image_path = (
            desktop_disk_image
            or Path(
                os.environ.get(
                    "DOCKER_DISK_IMAGE", str(Path.home() / DOCKER_DESKTOP_DISK)
                )
            )
        ).expanduser()
        image = image_path.stat()
        backing_free = shutil.disk_usage(image_path).free
        report.update(
            desktop_image_capacity_bytes=image.st_size,
            desktop_image_allocated_bytes=image.st_blocks * 512,
            desktop_backing_free_bytes=backing_free,
        )
        docker_free.append(backing_free)
    least_free = min(host_checkout, host_results, *docker_free)
    ready = least_free > 0 and least_free >= minimum
    report.update(
        status="space_available" if ready else "storage_budget_exceeded",
        ready=ready,
    )
    if before_build:
        report["build_peak_bytes"] = None
    return report


def inspect(
    *,
    before_build: bool = False,
    builder: str = PROJECT_BUILDER,
    desktop_disk_image: Path | None = None,
) -> dict:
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
        storage_report(
            info,
            before_build=before_build,
            builder=builder,
            desktop_disk_image=desktop_disk_image,
        )
        if before_build or source_ready
        else None
    )
    return {
        "checked_at": datetime.now(UTC).isoformat(),
        "architecture": info["Architecture"],
        "docker_version": info["ServerVersion"],
        "operating_system": info["OperatingSystem"],
        "cpu_available": info["NCPU"],
        "ram_available_bytes": info["MemTotal"],
        "storage_driver": info["Driver"],
        "driver_status": info.get("DriverStatus", []),
        "cgroup_version": info.get("CgroupVersion"),
        "ceilings": {
            "cpu": 1,
            "memory_bytes": 8_000_000_000,
            "docker_disk_setting_gb": 32,
        },
        "source_commit": COMMIT,
        "rust_toolchain": "1.95.0",
        "source_build": "image_available" if source_ready else "image_missing",
        "engine_supports_limits": required_limits,
        "storage": storage,
        "ready": required_limits
        and storage is not None
        and storage["ready"]
        and info["NCPU"] == 1,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--builder",
        default=PROJECT_BUILDER,
        help=f"Имя выделенного BuildKit, по умолчанию {PROJECT_BUILDER}",
    )
    parser.add_argument(
        "--desktop-disk-image",
        type=Path,
        help="Путь к Docker.raw, если файл перенесён из стандартной папки Docker Desktop",
    )
    parser.add_argument(
        "--before-build",
        action="store_true",
        help="Проверить ресурсы перед сборкой образа Codex через Compose",
    )
    parser.add_argument(
        "--shared-cpu",
        action="store_true",
        help="Флаг для совместимости. Проверка всегда требует ровно один CPU Docker",
    )
    args = parser.parse_args()
    try:
        report = inspect(
            before_build=args.before_build,
            builder=args.builder,
            desktop_disk_image=args.desktop_disk_image,
        )
    except (
        OSError,
        http.client.HTTPException,
        subprocess.SubprocessError,
        ValueError,
        KeyError,
    ):
        print("Не удалось подтвердить ресурсы Docker и хоста")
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

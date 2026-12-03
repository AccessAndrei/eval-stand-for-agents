"""Ресурсный preflight и допустимая нормализация lock без внешних обновлений."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import preflight
from scripts.build_codex import COMMIT, VERSION, normalize_lock, validate_version


@pytest.mark.parametrize("legacy_flags", [(), ("--shared-cpu",)])
@pytest.mark.parametrize(
    "cpu_count,image_revision,before_build,ready",
    [
        (1, None, True, True),
        (2, None, True, False),
        (1, None, False, False),
        (1, "different-commit", False, False),
        (1, COMMIT, False, True),
    ],
)
def test_compose_and_offline_readiness(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    cpu_count: int,
    image_revision: str | None,
    before_build: bool,
    ready: bool,
    legacy_flags: tuple[str, ...],
) -> None:
    def docker(args: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        if args[1] == "info":
            info = {
                "Architecture": "arm64",
                "ServerVersion": "29",
                "OperatingSystem": "Linux",
                "NCPU": cpu_count,
                "MemTotal": 8_000_000_000,
                "Driver": "overlay2",
                "MemoryLimit": True,
                "SwapLimit": True,
                "CpuCfsQuota": True,
            }
            return subprocess.CompletedProcess(args, 0, json.dumps(info))
        assert args[1:3] == ["image", "inspect"]
        labels = {
            "org.opencontainers.image.revision": image_revision,
            "org.eval-stand.codex-origin": "source_build",
            "org.eval-stand.codex-version": VERSION,
        }
        image = json.dumps([{"Config": {"Labels": labels}}])
        return subprocess.CompletedProcess(args, int(image_revision is None), image)

    monkeypatch.setattr(subprocess, "run", docker)
    monkeypatch.setattr(
        preflight, "storage_report", lambda *_args, **_kwargs: {"ready": True}
    )
    argv = ["preflight", *legacy_flags]
    if before_build:
        argv.append("--before-build")
    monkeypatch.setattr(sys, "argv", argv)

    assert preflight.main() == (0 if ready else 2)
    report = json.loads(capsys.readouterr().out)
    assert report["ready"] is ready
    assert report["cpu_available"] == cpu_count
    assert report["ceilings"]["cpu"] == 1
    assert "shared_cpu_requested" not in report
    assert "shared_cpu_verified" not in report


def test_storage_report_counts_cache_and_checks_docker_and_backing_space(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "runtime")
    monkeypatch.setenv("BUILDX_BUILDER", "builderother")
    monkeypatch.setenv("DOCKER_MIN_FREE_BYTES", "1024")
    disk = tmp_path / "Docker.raw"
    disk.touch()
    with disk.open("r+b") as stream:
        stream.truncate(32_000_000_000)
    space = {
        "/": {"free_bytes": 2000},
        "/docker-state": {"free_bytes": 3000},
    }
    monkeypatch.setattr(
        preflight, "engine_filesystems", lambda *_args, **_kwargs: space
    )
    monkeypatch.setattr(
        preflight,
        "engine_usage",
        lambda: {
            "ImageUsage": {
                "TotalSize": 5000,
                "Items": [
                    {
                        "RepoTags": ["runtime-harness:latest"],
                        "Id": "harness",
                        "Size": 3500,
                    },
                    {"RepoTags": ["runtime-proxy:latest"], "Id": "proxy", "Size": 2500},
                ],
            },
            "VolumeUsage": {
                "Items": [
                    {
                        "Name": "buildx_buildkit_builder0_state",
                        "UsageData": {"Size": 4200},
                    },
                    {
                        "Name": "buildx_buildkit_builderother0_state",
                        "UsageData": {"Size": 9000},
                    },
                    {
                        "Name": "runtime-gateway-state",
                        "UsageData": {"Size": 800},
                        "Labels": {"com.docker.compose.project": "runtime"},
                    },
                ],
            },
            "BuildCacheUsage": {"TotalSize": 1200},
        },
    )
    info = {"DockerRootDir": "/var/lib/docker", "OperatingSystem": "Docker Desktop"}
    report = preflight.storage_report(
        info, before_build=False, builder="builder", desktop_disk_image=disk
    )
    assert report["ready"] is True
    assert report["phase"] == "runtime"
    assert report["buildkit_builder"] == "builder"
    assert report["engine_images_deduplicated_bytes"] == 5000
    assert report["project_buildkit_volume_bytes"] == {
        "buildx_buildkit_builder0_state": 4200
    }
    assert report["project_state_volume_bytes"] == {"runtime-gateway-state": 800}
    assert report["desktop_image_capacity_bytes"] == 32_000_000_000
    assert report["desktop_image_allocated_bytes"] < disk.stat().st_size
    build = preflight.storage_report(info, before_build=True, desktop_disk_image=disk)
    assert build["ready"] is True
    assert build["phase"] == "build"
    assert build["build_peak_bytes"] is None
    assert build["buildkit_builder"] == "eval-stand-compose"
    assert build["project_buildkit_volume_bytes"] == {}
    space["/docker-state"]["free_bytes"] = 512
    assert (
        preflight.storage_report(info, before_build=False, desktop_disk_image=disk)[
            "ready"
        ]
        is False
    )
    monkeypatch.setenv("DOCKER_MIN_FREE_BYTES", "0")
    space["/docker-state"]["free_bytes"] = 0
    assert (
        preflight.storage_report(info, before_build=True, desktop_disk_image=disk)[
            "status"
        ]
        == "storage_budget_exceeded"
    )


def test_lock_normalization_changes_only_local_workspace_versions(
    tmp_path: Path,
) -> None:
    (tmp_path / "Cargo.toml").write_text('[workspace.package]\nversion="0.159.3"\n')
    (tmp_path / "cli").mkdir()
    (tmp_path / "cli/Cargo.toml").write_text(
        '[package]\nname="codex-cli"\nversion.workspace=true\n'
    )
    (tmp_path / "Cargo.lock").write_text("""version = 4

[[package]]
name = "codex-cli"
version = "0.0.0"
dependencies = ["serde"]

[[package]]
name = "serde"
version = "1.0.200"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "unchanged"
""")
    report = normalize_lock(tmp_path)
    assert report["workspace_version_changes"] == {"codex-cli": ("0.0.0", "0.159.3")}
    assert report["external_dependencies_unchanged"] is True
    assert 'version = "1.0.200"' in (tmp_path / "Cargo.lock").read_text()
    assert 'checksum = "unchanged"' in (tmp_path / "Cargo.lock").read_text()
    saved = json.loads(
        (tmp_path / ".build-evidence/lock-normalization.json").read_text()
    )
    assert saved["before_sha256"] != saved["after_sha256"]
    assert (
        "-version"
        in (tmp_path / ".build-evidence/lock-normalization.patch").read_text()
    )
    second = normalize_lock(tmp_path)
    assert second["workspace_version_changes"] == {}


def test_exact_binary_version_is_required() -> None:
    validate_version("codex-cli 0.159.3\n")
    with pytest.raises(ValueError):
        validate_version("codex-cli 0.0.0")

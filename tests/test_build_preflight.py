"""Ресурсный preflight и допустимая нормализация lock без внешних обновлений."""

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import preflight
from scripts.build_codex import COMMIT, VERSION, normalize_lock, validate_version


@pytest.mark.parametrize(
    "operating_system,cpu_count,image_revision,before_build,missing_limit,ready",
    [
        ("Linux", 1, None, True, None, True),
        ("Docker Desktop", 1, None, True, None, True),
        ("Docker Desktop", 8, None, True, None, True),
        ("Linux", 1, None, False, None, False),
        ("Linux", 1, "different-commit", False, None, False),
        ("Docker Desktop", 8, COMMIT, False, None, True),
        ("Linux", 8, COMMIT, False, "MemoryLimit", False),
        ("Linux", 8, COMMIT, False, "SwapLimit", False),
        ("Linux", 8, COMMIT, False, "CpuCfsQuota", False),
    ],
)
def test_compose_and_offline_readiness(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    operating_system: str,
    cpu_count: int,
    image_revision: str | None,
    before_build: bool,
    missing_limit: str | None,
    ready: bool,
) -> None:
    probes = []

    def docker(args: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        if args[1] == "info":
            info = {
                "Architecture": "arm64",
                "ServerVersion": "29",
                "OperatingSystem": operating_system,
                "NCPU": cpu_count,
                "MemTotal": 8_000_000_000,
                "Driver": "overlay2",
                "CgroupVersion": "2",
                "MemoryLimit": missing_limit != "MemoryLimit",
                "SwapLimit": missing_limit != "SwapLimit",
                "CpuCfsQuota": missing_limit != "CpuCfsQuota",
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

    def storage_report(*, before_build: bool) -> dict[str, bool]:
        probes.append(before_build)
        return {"ready": True}

    monkeypatch.setattr(preflight, "require_local_engine", lambda: None)
    monkeypatch.setattr(subprocess, "run", docker)
    monkeypatch.setattr(preflight, "storage_report", storage_report)
    argv = ["preflight"]
    if before_build:
        argv.append("--before-build")
    monkeypatch.setattr(sys, "argv", argv)

    assert preflight.main() == (0 if ready else 2)
    report = json.loads(capsys.readouterr().out)
    assert report["ready"] is ready
    assert report["cgroup_version"] == "2"
    assert probes == (
        [before_build] if before_build or image_revision == COMMIT else []
    )
    assert "ceilings" not in report


@pytest.mark.parametrize(
    "host,context,endpoint,socket_exists,local",
    [
        ("unix:///valid.sock", None, "unix:///valid.sock", True, True),
        ("unix:///missing.sock", None, "unix:///missing.sock", False, False),
        ("tcp://remote:2376", None, "tcp://remote:2376", False, False),
        ("unix:///valid.sock", "remote", "unix:///valid.sock", True, True),
        ("ssh://remote", "local", "ssh://remote", False, False),
        (None, "remote", "ssh://remote", False, False),
        (None, None, "unix:///default.sock", True, True),
    ],
)
def test_preflight_validates_effective_local_socket_before_engine_commands(
    monkeypatch: pytest.MonkeyPatch,
    host: str | None,
    context: str | None,
    endpoint: str,
    socket_exists: bool,
    local: bool,
) -> None:
    for key, value in (("DOCKER_HOST", host), ("DOCKER_CONTEXT", context)):
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)
    queries = []
    checked_sockets = []

    def docker(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        assert args == [
            "docker",
            "context",
            "inspect",
            "--format",
            "{{.Endpoints.docker.Host}}",
        ]
        assert "env" not in _kwargs
        queries.append(args)
        return subprocess.CompletedProcess(args, 0, endpoint + "\n")

    def is_socket(path: Path) -> bool:
        checked_sockets.append(path)
        return socket_exists

    monkeypatch.setattr(subprocess, "run", docker)
    monkeypatch.setattr(Path, "is_socket", is_socket)
    if local:
        preflight.require_local_engine()
    else:
        with pytest.raises(ValueError, match="Unix-сокет"):
            preflight.inspect(before_build=True)
    assert len(queries) == 1
    assert checked_sockets == (
        [Path(endpoint.removeprefix("unix://"))]
        if endpoint.startswith("unix:///")
        else []
    )


@pytest.mark.parametrize("timeout", [False, True])
def test_preflight_reports_stage_without_leaking_docker_output(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], timeout: bool
) -> None:
    secret = "private-docker-credential"

    def docker(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        if timeout:
            raise subprocess.TimeoutExpired([*args, secret], 15, stderr=secret)
        raise subprocess.CalledProcessError(125, [*args, secret], stderr=secret)

    monkeypatch.setattr(subprocess, "run", docker)
    monkeypatch.setattr(
        preflight,
        "inspect",
        lambda *, before_build: preflight.engine_filesystems(before_build=before_build),
    )
    monkeypatch.setattr(sys, "argv", ["preflight"])

    assert preflight.main() == 2
    output = capsys.readouterr().out
    assert "файловые системы Docker" in output
    assert ("TimeoutExpired" if timeout else "CalledProcessError") in output
    if not timeout:
        assert "125" in output
    assert secret not in output


def test_preflight_invalid_endpoint_reports_stage_without_endpoint(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    secret = "private-docker-endpoint"
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda args, **_kwargs: subprocess.CompletedProcess(args, 0, secret),
    )
    monkeypatch.setattr(sys, "argv", ["preflight"])

    assert preflight.main() == 2
    output = capsys.readouterr().out
    assert "контекст Docker" in output
    assert "ValueError" in output
    assert secret not in output


@pytest.mark.parametrize("before_build", [False, True])
def test_engine_filesystems_probes_anonymous_volume_on_docker_engine(
    monkeypatch: pytest.MonkeyPatch, before_build: bool
) -> None:
    def docker(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        assert "--rm" in args
        assert "--read-only" in args
        mount = args[args.index("--mount") + 1]
        assert mount == "type=volume,dst=/docker-state,volume-nocopy"
        assert args[args.index("--entrypoint") + 1] == "/usr/bin/stat"
        assert args[-2:] == ["/", "/docker-state"]
        return subprocess.CompletedProcess(args, 0, "4096 100 50 40\n4096 200 70 60\n")

    monkeypatch.setattr(subprocess, "run", docker)
    filesystems = preflight.engine_filesystems(before_build=before_build)

    assert filesystems["/"]["free_bytes"] == 4096 * 40
    assert filesystems["/docker-state"]["free_bytes"] == 4096 * 60


def test_storage_report_checks_both_engine_and_host_filesystems(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    checkout = tmp_path.resolve()
    results = checkout / "results"
    results.mkdir()
    monkeypatch.chdir(checkout)
    monkeypatch.setenv("RESULTS_PATH", str(results))
    monkeypatch.setenv("DOCKER_MIN_FREE_BYTES", "1024")
    host_free = {checkout: 4000, results: 5000}
    space = {
        "/": {"free_bytes": 2000},
        "/docker-state": {"free_bytes": 3000},
    }
    monkeypatch.setattr(
        preflight, "engine_filesystems", lambda *_args, **_kwargs: space
    )
    monkeypatch.setattr(
        preflight.shutil,
        "disk_usage",
        lambda path: SimpleNamespace(free=host_free[path]),
    )
    report = preflight.storage_report(before_build=False)
    assert report["ready"] is True
    assert report["phase"] == "runtime"
    assert report["host_checkout_free_bytes"] == 4000
    assert report["host_results_free_bytes"] == 5000
    assert report["docker_filesystems"] == space
    build = preflight.storage_report(before_build=True)
    assert build["ready"] is True
    assert build["phase"] == "build"
    for path in host_free:
        original_free = host_free[path]
        host_free[path] = 512
        assert preflight.storage_report(before_build=False)["ready"] is False
        host_free[path] = original_free
    for filesystem in space.values():
        original_free = filesystem["free_bytes"]
        filesystem["free_bytes"] = 512
        assert preflight.storage_report(before_build=False)["ready"] is False
        filesystem["free_bytes"] = original_free
    monkeypatch.setenv("DOCKER_MIN_FREE_BYTES", "0")
    space["/docker-state"]["free_bytes"] = 0
    assert (
        preflight.storage_report(before_build=True)["status"]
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

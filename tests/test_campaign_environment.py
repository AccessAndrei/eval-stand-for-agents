import json
from pathlib import Path

import pytest

from baf.runner.mounted_files import MAX_WORKTREE_BYTES
from scripts import campaign_environment


@pytest.mark.parametrize(
    ("expected_slots", "manager_slots", "harness_slots"),
    [(None, 4, 4), (2, 2, 2), (2, 4, 2), (2, 2, 4), (2, 4, 4)],
)
def test_capture_checks_slots_and_records_attested_environment(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    expected_slots: int | None,
    manager_slots: int,
    harness_slots: int,
) -> None:
    plan = tmp_path / "plan.json"
    output = tmp_path / "environment.json"
    args = ["campaign_environment", str(plan), str(output)]
    if expected_slots is not None:
        args.extend(["--slots", str(expected_slots)])
    monkeypatch.setattr("sys.argv", args)
    gateway = "http://127.0.0.1:8080"
    plan.write_text(
        json.dumps(
            {
                "pairs": [
                    {"gateway": gateway, "profile": profile}
                    for profile in ("terra", "luna", "deepseek")
                ]
            }
        )
    )
    limits = {
        "nano_cpus": 500_000_000,
        "memory_bytes": 320_000_000,
        "pids": 64,
        "tmpfs_bytes": 8_000_000,
    }
    compose_responses = {
        ("port", "gateway", "8080"): "127.0.0.1:8080",
        ("exec", "-T", "sandbox-manager", "python", "-"): json.dumps(
            {"sandbox": "sandbox:local", "slots": manager_slots, "limits": limits}
        ),
        ("exec", "-T", "harness", "printenv", "MOUNTED_SESSION_SLOTS"): str(
            harness_slots
        ),
        ("ps", "--quiet", "harness"): "live-harness",
        (
            "exec",
            "-T",
            "sandbox-manager",
            "dpkg-query",
            "--admindir=/opt/eval-stand-workspace-driver/rootfs/var/lib/dpkg",
            "-W",
            "-f=${Version}",
            "sshfs",
        ): "3.7.3-1.2~deb12u1",
    }

    def fake_docker(*args: str, source: bytes | None = None) -> str:
        if args[:5] == ("compose", "exec", "-T", "llm-proxy", "python"):
            assert args[5] == "-"
            assert source == campaign_environment.PROVIDER_CHECK
            checked_profiles.append(args[6])
            return "200"
        if args[0] == "compose":
            if args[-1] == "-":
                assert source == campaign_environment.MANAGER_CONFIG
            return compose_responses[args[1:]]
        assert args in {
            ("image", "inspect", "--format", "{{.Id}}", "sandbox:local"),
            ("inspect", "--format", "{{.Image}}", "live-harness"),
        }
        return {"sandbox:local": "sha256:sandbox", "live-harness": "sha256:harness"}[
            args[-1]
        ]

    checked_profiles: list[str] = []
    monkeypatch.setattr(campaign_environment, "docker", fake_docker)
    monkeypatch.setattr(
        campaign_environment.subprocess, "check_output", lambda *_args, **_kw: "abc\n"
    )

    if {manager_slots, harness_slots} != {expected_slots or 4}:
        with pytest.raises(SystemExit) as failure:
            campaign_environment.main()
        assert failure.value.code == 1
        assert (
            f"Число слотов должно быть равно 2, в Sandbox Manager {manager_slots}, в Harness {harness_slots}"
            in capsys.readouterr().err
        )
        assert not output.exists()
        return

    assert campaign_environment.main() == 0
    assert json.loads(output.read_bytes()) == {
        "server_commit": "abc",
        "sandbox_image_id": "sha256:sandbox",
        "harness_image_id": "sha256:harness",
        "mount_type": "fuse.sshfs",
        "mount_version": "3.7.3-1.2~deb12u1",
        "limits": {**limits, "workspace_write_bytes": MAX_WORKTREE_BYTES},
    }
    assert checked_profiles == ["deepseek", "luna", "terra"]


def test_other_gateway_rejected_before_inspecting_running_services(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"pairs": [{"gateway": "http://127.0.0.1:7777"}]}))

    def local_gateway(*args: str) -> str:
        assert args == ("compose", "port", "gateway", "8080")
        return "127.0.0.1:8080"

    monkeypatch.setattr(campaign_environment, "docker", local_gateway)
    with pytest.raises(ValueError, match="URL Gateway"):
        campaign_environment.capture(plan)


def test_missing_provider_credential_blocks_campaign_capture(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    plan = tmp_path / "plan.json"
    plan.write_text(
        json.dumps(
            {
                "pairs": [
                    {"gateway": "http://127.0.0.1:8080", "profile": profile}
                    for profile in ("luna", "deepseek")
                ]
            }
        )
    )
    output = tmp_path / "environment.json"
    monkeypatch.setattr("sys.argv", ["campaign_environment", str(plan), str(output)])

    def fake_docker(*args: str, source: bytes | None = None) -> str:
        if args == ("compose", "port", "gateway", "8080"):
            return "127.0.0.1:8080"
        assert args[:6] == ("compose", "exec", "-T", "llm-proxy", "python", "-")
        assert source == campaign_environment.PROVIDER_CHECK
        return {"deepseek": "200", "luna": "401"}[args[6]]

    monkeypatch.setattr(campaign_environment, "docker", fake_docker)
    with pytest.raises(SystemExit) as failure:
        campaign_environment.main()
    assert failure.value.code == 1
    assert "Проверка профиля luna в LLM proxy: HTTP 401" in capsys.readouterr().err
    assert not output.exists()

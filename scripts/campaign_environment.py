"""Сохраняет параметры общего Compose-стека перед запуском БАФ."""

import argparse
import json
import subprocess
from pathlib import Path
from typing import Any

from baf.runner.mounted_files import MAX_WORKTREE_BYTES
from contracts.mounted import validate_mounted
from scripts.runtime_bench import BenchmarkError, docker
from services.common import mounted_session_slots
from services.common.storage import atomic_json

PROVIDER_CHECK = b"""\
import os
import sys
from contextlib import closing
from http.client import HTTPConnection

with closing(HTTPConnection("127.0.0.1", 8000, timeout=5)) as connection:
    connection.request(
        "GET",
        "/v1/profiles/" + sys.argv[1],
        headers={"Authorization": "Bearer " + os.environ["INTERNAL_TOKEN"]},
    )
    with connection.getresponse() as response:
        print(response.status)
"""

MANAGER_CONFIG = b"""\
import json
import os

from services.sandbox_manager.config import Limits

limits = Limits(nano_cpus=int(os.environ["SANDBOX_NANO_CPUS"]))
print(json.dumps({
    "sandbox": os.environ["SANDBOX_IMAGE"],
    "slots": int(os.environ["MOUNTED_SESSION_SLOTS"]),
    "limits": {
        "nano_cpus": limits.nano_cpus,
        "memory_bytes": limits.memory - limits.collector_memory,
        "pids": limits.pids,
        "tmpfs_bytes": limits.temporary,
    },
}))
"""


def capture(plan: Path, *, slots: int = 4) -> dict[str, Any]:
    slots = mounted_session_slots(slots)
    gateway = "http://" + docker("compose", "port", "gateway", "8080")
    pairs = json.loads(plan.read_bytes())["pairs"]
    if {pair["gateway"].rstrip("/") for pair in pairs} != {gateway}:
        raise ValueError(f"URL Gateway в плане должен совпадать с {gateway}")

    profiles = set()
    for pair in pairs:
        profile = pair["profile"]
        validate_mounted("profile", profile)
        profiles.add(profile)
    for profile in sorted(profiles):
        status = docker(
            "compose",
            "exec",
            "-T",
            "llm-proxy",
            "python",
            "-",
            profile,
            source=PROVIDER_CHECK,
        )
        if status != "200":
            raise ValueError(f"Проверка профиля {profile} в LLM proxy: HTTP {status}")

    manager = json.loads(
        docker(
            "compose",
            "exec",
            "-T",
            "sandbox-manager",
            "python",
            "-",
            source=MANAGER_CONFIG,
        )
    )
    manager_slots = mounted_session_slots(manager["slots"])
    harness_slots = mounted_session_slots(
        docker("compose", "exec", "-T", "harness", "printenv", "MOUNTED_SESSION_SLOTS")
    )
    if manager_slots != slots or harness_slots != slots:
        raise ValueError(
            f"Число слотов должно быть равно {slots}, в Sandbox Manager {manager_slots}, в Harness {harness_slots}"
        )
    harness = docker("compose", "ps", "--quiet", "harness")
    version = docker(
        "compose",
        "exec",
        "-T",
        "sandbox-manager",
        "dpkg-query",
        "--admindir=/opt/eval-stand-workspace-driver/rootfs/var/lib/dpkg",
        "-W",
        "-f=${Version}",
        "sshfs",
    )
    return {
        "server_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip(),
        "sandbox_image_id": docker(
            "image", "inspect", "--format", "{{.Id}}", manager["sandbox"]
        ),
        "harness_image_id": docker("inspect", "--format", "{{.Image}}", harness),
        "mount_type": "fuse.sshfs",
        "mount_version": version,
        "limits": {**manager["limits"], "workspace_write_bytes": MAX_WORKTREE_BYTES},
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--slots", type=mounted_session_slots, default=4, help="Число слотов в стеке"
    )
    args = parser.parse_args()
    try:
        environment = capture(args.plan, slots=args.slots)
        if args.output.exists():
            if json.loads(args.output.read_bytes()) != environment:
                raise ValueError("Изменилась среда кампании. Укажите новый OUTPUT")
        else:
            args.output.parent.mkdir(exist_ok=True, parents=True)
            atomic_json(args.output, environment)
    except (
        BenchmarkError,
        KeyError,
        OSError,
        ValueError,
        subprocess.SubprocessError,
    ) as error:
        parser.exit(1, f"Среда БАФ: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

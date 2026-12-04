"""Граница между доверенным чекером и кодом из рабочего дерева БАФ."""

import json
import os
import subprocess
from base64 import b64encode
from pathlib import Path

import pytest

from baf.runner import python_grader
from baf.runner.mounted_files import WorkspaceTreeError


def test_only_inputs_and_selected_files_cross_the_boundary(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    source = b"raise RuntimeError('source must never run on the host')\n"
    (tmp_path / "answer.py").write_bytes(source)
    (tmp_path / "unrelated.py").write_text("private file")

    def execute(payload: bytes) -> tuple[int, bytes, bool]:
        assert json.loads(payload) == {
            "files": {"answer.py": b64encode(source).decode("ascii")},
            "kind": "function",
            "module": "answer",
            "function": "solve",
            "inputs": [["test input"]],
        }
        return 0, b'["expected only on host"]', False

    monkeypatch.setattr(python_grader, "_execute", execute)
    assert python_grader.check_function(
        tmp_path, "answer", "solve", [(("test input",), "expected only on host")]
    ) == {"pass": True, "reason": "ok"}


@pytest.mark.parametrize(
    ("reply", "passed"),
    [
        ((0, b"[1]", False), True),
        ((0, b"[true]", False), False),
        ((0, b"[NaN]", False), False),
        ((0, b"[1] but invalid JSON", False), False),
        ((0, b"[1]", True), False),
        ((1, b"[1]", False), False),
        ((124, b"", False), False),
    ],
)
def test_verdict_requires_well_formed_typed_output(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    reply: tuple[int, bytes, bool],
    passed: bool,
) -> None:
    (tmp_path / "answer.py").touch()
    monkeypatch.setattr(python_grader, "_execute", lambda _payload: reply)
    assert (
        python_grader.check_function(tmp_path, "answer", "solve", [((1,), 1)])["pass"]
        is passed
    )


def test_invalid_source_does_not_start_container(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def unexpected(_payload: bytes) -> None:
        pytest.fail("Недопустим запуск контейнера для отсутствующего файла или ссылки")

    monkeypatch.setattr(python_grader, "_execute", unexpected)
    work = tmp_path / "work"
    work.mkdir()
    cases = [((1,), 1)]
    assert python_grader.check_function(work, "answer", "solve", cases)["pass"] is False
    outside = tmp_path / "outside.py"
    outside.write_text("sensitive")
    (work / "answer.py").symlink_to(outside)
    with pytest.raises(WorkspaceTreeError):
        python_grader.check_function(work, "answer", "solve", cases)


@pytest.mark.parametrize(
    ("report", "passed"), [(b"[3,1,0]", True), (b"[3,0,0]", False)]
)
def test_agent_tests_need_to_catch_invalid_implementation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, report: bytes, passed: bool
) -> None:
    answer = tmp_path / "answer.py"
    answer.write_text("def solve(): return True")
    (tmp_path / "test_answer.py").touch()
    requests = []

    def execute(payload: bytes) -> tuple[int, bytes, bool]:
        requests.append(json.loads(payload))
        return 0, b"[3,0,0]" if len(requests) == 1 else report, False

    monkeypatch.setattr(python_grader, "_execute", execute)
    substitute = "def solve(): return False"
    result = python_grader.run_unittest(
        tmp_path,
        "answer",
        "test_answer",
        min_tests=3,
        failing_module_source=substitute,
    )
    assert result["pass"] is passed
    original, mutated = requests
    original["files"]["answer.py"] = b64encode(substitute.encode()).decode("ascii")
    original["mutant"] = True
    assert original == mutated
    assert answer.read_text() == "def solve(): return True"


def test_cli_timeout_forces_cleanup_in_same_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    commands = []
    monkeypatch.setattr(python_grader, "_docker_host", lambda: "unix:///grader.sock")

    def cli(
        command: list[str], env: dict[str, str]
    ) -> subprocess.CompletedProcess[bytes]:
        commands.append(command)
        assert set(env) == {"PATH"}
        if command[5] == "info":
            assert command[6:] == ["--format", "{{json .}}"]
            info = {
                "MemoryLimit": True,
                "SwapLimit": True,
                "CpuCfsQuota": True,
                "PidsLimit": True,
            }
            return subprocess.CompletedProcess(
                command, 0, json.dumps(info).encode(), b""
            )
        return subprocess.CompletedProcess(command, 0, b"", b"")

    async def run(command: list[str], env: dict[str, str], payload: bytes) -> None:
        commands.append(command)
        assert set(env) == {"PATH"}
        assert not tuple(Path(command[2]).iterdir())
        assert b"source" == payload
        raise TimeoutError

    monkeypatch.setattr(python_grader, "_docker_cli", cli)
    monkeypatch.setattr(python_grader, "_run_bounded", run)
    with pytest.raises(python_grader.GraderError, match="завершение"):
        python_grader._execute(b"source")
    info, execution, cleanup = commands
    assert info[:5] == execution[:5] == cleanup[:5]
    assert cleanup[5:] == ["rm", "--force", execution[9]]


_REQUIRES_DOCKER = pytest.mark.skipif(
    os.getenv("BAF_GRADER_DOCKER_TEST") != "1",
    reason="Требуется собранный образ Docker для проверки кода БАФ",
)


@pytest.mark.parametrize(
    ("source", "passed", "message"),
    [
        ("return value * 2", True, "ok"),
        ("return value", False, "Проверка кода не пройдена"),
        ("while True: pass", False, "Код превысил лимит времени или ресурсов"),
        ("print('x' * 70000); return value * 2", False, "Код превысил лимит вывода"),
    ],
)
@pytest.mark.docker
@_REQUIRES_DOCKER
def test_real_docker_check_function(
    tmp_path: Path, source: str, passed: bool, message: str
) -> None:
    (tmp_path / "answer.py").write_text(f"def solve(value):\n    {source}\n")
    assert python_grader.check_function(tmp_path, "answer", "solve", [((2,), 4)]) == {
        "pass": passed,
        "reason": message,
    }


@pytest.mark.docker
@_REQUIRES_DOCKER
def test_real_docker_boundary(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("CLIENT_TOKEN", "grader-canary")
    canary = tmp_path / "canary.txt"
    canary.write_text("grader-canary")
    (tmp_path / "answer.py").write_text(
        """
import os
import socket
from pathlib import Path

IFF_UP, IFF_LOOPBACK, RTF_UP = 0x1, 0x8, 0x1

def observe(host_file):
    status = dict(
        line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines()
    )
    fs = os.statvfs("/work")
    cgroup = Path("/sys/fs/cgroup")
    cpu, period = map(int, (cgroup / "cpu.max").read_text().split())

    net = Path("/sys/class/net")
    interfaces = {
        name: int((net / name / "flags").read_text(), 16)
        for _, name in socket.if_nameindex()
    }
    loopback = {name for name, flags in interfaces.items() if flags & IFF_LOOPBACK}
    ipv4 = Path("/proc/net/route").read_text().splitlines()[1:]
    routes = [(row[0], int(row[3], 16)) for row in map(str.split, ipv4)]
    ipv6_table = Path("/proc/net/ipv6_route")
    if ipv6_table.is_file():
        ipv6 = ipv6_table.read_text().splitlines()
        routes.extend((row[-1], int(row[-2], 16)) for row in map(str.split, ipv6))

    return {
        "uid": os.getuid(),
        "no_new_privileges": int(status["NoNewPrivs"]),
        "effective_capabilities": int(status["CapEff"], 16),
        "root_read_only": bool(os.statvfs("/").f_flag & os.ST_RDONLY),
        "work_bytes": fs.f_blocks * fs.f_frsize,
        "cpu_quota": cpu / period,
        "memory_bytes": int((cgroup / "memory.max").read_text()),
        "swap_bytes": int((cgroup / "memory.swap.max").read_text()),
        "pids_limit": int((cgroup / "pids.max").read_text()),
        "active_nonloopback_interfaces": sorted(
            name for name, flags in interfaces.items() if flags & IFF_UP and name not in loopback
        ),
        "active_nonloopback_routes": sorted(
            {name for name, flags in routes if flags & RTF_UP and name not in loopback}
        ),
        "has_client_token": "CLIENT_TOKEN" in os.environ,
        "has_docker_socket": os.path.exists("/var/run/docker.sock"),
        "has_host_file": os.path.exists(host_file),
    }
"""
    )
    observed = {}

    def record(value: object) -> bool:
        assert isinstance(value, list) and len(value) == 1
        assert isinstance(value[0], dict)
        observed.update(value[0])
        return True

    result = python_grader._check(
        tmp_path,
        ("answer.py",),
        {
            "kind": "function",
            "module": "answer",
            "function": "observe",
            "inputs": [[str(canary)]],
        },
        record,
    )
    assert result == {"pass": True, "reason": "ok"}
    work_bytes = observed.pop("work_bytes")
    assert 0 < work_bytes < 4_100_000, observed
    assert observed == {
        "uid": 1000,
        "no_new_privileges": 1,
        "effective_capabilities": 0,
        "root_read_only": True,
        "cpu_quota": 0.1,
        "memory_bytes": 64_000_000,
        "swap_bytes": 0,
        "pids_limit": 16,
        "active_nonloopback_interfaces": [],
        "active_nonloopback_routes": [],
        "has_client_token": False,
        "has_docker_socket": False,
        "has_host_file": False,
    }


@pytest.mark.docker
@_REQUIRES_DOCKER
def test_real_docker_generated_tests(tmp_path: Path) -> None:
    (tmp_path / "answer.py").write_text("def solve(value): return value * 2\n")
    (tmp_path / "test_answer.py").write_text(
        "import unittest\n"
        "from answer import solve\n"
        "class AnswerTests(unittest.TestCase):\n"
        "    def test_answer(self):\n"
        "        self.assertEqual(solve(2), 4)\n"
    )
    assert python_grader.run_unittest(tmp_path, "answer", "test_answer") == {
        "pass": True,
        "reason": "ok",
    }

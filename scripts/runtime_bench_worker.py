"""Фиксированные операции замеров внутри Linux-контейнеров стенда."""

from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import sys
from collections.abc import Callable
from pathlib import Path
from time import perf_counter_ns
from typing import Any
from urllib.parse import urlsplit

TREE_DIRS = 8
FILES_PER_DIR = 8
SMALL_BYTES = 4 * 1024
LARGE_BYTES = 8 * 1024 * 1024
WRITE_BYTES = 1024 * 1024
SMALL_DATA = bytes(range(256)) * (SMALL_BYTES // 256)
FS_METRICS = ("stat", "walk", "read_small", "read_large", "write")


def small_paths(root: Path) -> list[Path]:
    return [
        root / "tree" / f"dir-{directory}" / f"file-{file}.bin"
        for directory in range(TREE_DIRS)
        for file in range(FILES_PER_DIR)
    ]


def fixture(root: Path) -> None:
    root.mkdir()
    for path in small_paths(root):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(SMALL_DATA)
    (root / "large.bin").write_bytes(SMALL_DATA * (LARGE_BYTES // SMALL_BYTES))


def write_file(root: Path, trial: int) -> Path:
    return root / f"written-{trial}.bin"


def write_data(trial: int) -> bytes:
    return bytes([trial]) * WRITE_BYTES


def sshfs_mount(mountinfo: str) -> bool:
    for row in mountinfo.splitlines():
        head, separator, tail = row.partition(" - ")
        fields = head.split()
        if separator and len(fields) >= 6 and fields[4] == "/work":
            return tail.split()[0] == "fuse.sshfs" and "rw" in fields[5].split(",")
    return False


def measure_filesystem(root: Path, repeats: int) -> list[dict[str, int]]:
    small = small_paths(root)
    expected_small = [SMALL_DATA] * len(small)
    expected_large = SMALL_DATA * (LARGE_BYTES // SMALL_BYTES)

    def walk_tree() -> set[Path]:
        return {
            Path(directory) / name
            for directory, _, names in os.walk(root / "tree")
            for name in names
        }

    def timed(name: str, operation: Callable[[], object], expected: object) -> int:
        start = perf_counter_ns()
        observed = operation()
        elapsed = perf_counter_ns() - start
        if observed != expected:
            raise RuntimeError(f"{name}_result_mismatch")
        return elapsed

    expected_paths = set(small)
    large = root / "large.bin"
    trials = []
    for trial in range(1, repeats + 1):
        samples = {
            "stat_ns": timed("stat", lambda: small[0].stat().st_size, SMALL_BYTES),
            "walk_ns": timed("walk", walk_tree, expected_paths),
            "read_small_ns": timed(
                "read_small",
                lambda: [file.read_bytes() for file in small],
                expected_small,
            ),
            "read_large_ns": timed("read_large", large.read_bytes, expected_large),
        }
        output, data = write_file(root, trial), write_data(trial)
        start = perf_counter_ns()
        with output.open("xb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        samples["write_ns"] = perf_counter_ns() - start
        trials.append(samples)
    return trials


async def memory(sandbox: str | None) -> dict[str, int]:
    available = next(
        line.split()[1]
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith("MemAvailable:")
    )
    result = {"engine_available_bytes": int(available) * 1024}
    if sandbox is None:
        return result

    import aiohttp

    connector = aiohttp.UnixConnector(path="/var/run/docker.sock")
    async with aiohttp.ClientSession(
        connector=connector, timeout=aiohttp.ClientTimeout(total=10), trust_env=False
    ) as http:
        async with http.get(
            f"http://localhost/containers/{sandbox}/stats?stream=false&one-shot=true",
            allow_redirects=False,
        ) as reply:
            reply.raise_for_status()
            usage = (await reply.json())["memory_stats"]["usage"]
    if type(usage) is not int or usage <= 0:
        raise RuntimeError("sandbox_memory_unconfirmed")
    result["sandbox_cgroup_bytes"] = usage
    return result


async def exec_latency(session: str) -> int:
    import aiohttp

    from services.common.processes import stop_group
    from services.gateway.clients import Client
    from services.harness.rpc import Rpc

    project = os.environ["PROJECT_ID"]
    url = os.environ["MANAGER_URL"]
    async with aiohttp.ClientSession(
        cookie_jar=aiohttp.DummyCookieJar(), trust_env=False
    ) as http:
        client = Client(url, os.environ["MANAGER_TOKEN"], project, session=http)
        status = await client.request("GET", f"/v1/environments/by-session/{session}")
        if status["session_id"] != session or status["state"] != "ready":
            raise RuntimeError("sandbox_not_ready")
        handle, run = status["handle"], secrets.token_hex(16)
        path = f"/v1/environments/{handle}"
        turn = {
            "version": "v1",
            "project_id": project,
            "session_id": session,
            "handle": handle,
            "run_id": run,
        }
        await client.request("POST", f"{path}/runs", {**turn, "timeout_s": 45})
        relay = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "services.harness.relay",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            start_new_session=True,
            env={
                **os.environ,
                "MANAGER_TUNNEL_URL": f"http://{urlsplit(url).hostname}:8082",
                "SANDBOX_HANDLE": handle,
                "SANDBOX_SESSION_ID": session,
                "RUN_ID": run,
            },
        )
        assert relay.stdout is not None and relay.stdin is not None
        exited: asyncio.Future[tuple[int, dict[str, Any]]] = (
            asyncio.get_running_loop().create_future()
        )

        async def on_event(event: dict[str, Any]) -> None:
            if event.get("method") == "process/exited" and not exited.done():
                exited.set_result((perf_counter_ns(), event["params"]))

        rpc = Rpc(relay.stdout, relay.stdin, on_event)
        reader = asyncio.create_task(rpc.read())
        try:
            await rpc.call("initialize", {"clientName": "runtime-bench"}, timeout=12)
            await rpc.send({"method": "initialized", "params": {}})
            started = perf_counter_ns()
            result = await rpc.call(
                "process/start",
                {
                    "argv": ["/bin/true"],
                    "cwd": "file:///work",
                    "env": {"PATH": "/usr/bin:/bin"},
                    "processId": "benchmark",
                    "tty": False,
                    "pipeStdin": False,
                },
                timeout=12,
            )
            ended, outcome = await asyncio.wait_for(exited, timeout=12)
            if (
                result.get("processId") != "benchmark"
                or outcome.get("processId") != "benchmark"
                or outcome.get("exitCode") != 0
            ):
                raise RuntimeError("sandbox_exec_failed")
            collected = await client.request(
                "POST", f"{path}/collect", turn, timeout=48
            )
            if (
                collected.get("writers_stopped") is not True
                or collected.get("collection_status") != "complete"
            ):
                raise RuntimeError("sandbox_exec_cleanup_unconfirmed")
            return ended - started
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
            if not await stop_group(relay):
                raise RuntimeError("benchmark_relay_cleanup_unconfirmed")


def main() -> None:
    action, *args = sys.argv[1:]
    if action == "fs":
        if not sshfs_mount(Path("/proc/self/mountinfo").read_text()):
            raise RuntimeError("rw_sshfs_mount_unconfirmed")
        result = measure_filesystem(Path("/work"), int(args[0]))
    elif action == "memory":
        result = asyncio.run(memory(args[0] if args else None))
    elif action == "exec":
        result = asyncio.run(exec_latency(args[0]))
    else:
        raise ValueError("Неизвестный замер")
    print(json.dumps(result))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        code = type(error).__name__
        if type(error) is RuntimeError and re.fullmatch(r"[a-z_]+", str(error)):
            code = str(error)
        print(f"bench: {code}", file=sys.stderr)
        raise SystemExit(1) from None

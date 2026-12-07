"""Проверка реального SSHFS, изоляции и отказов на локальном mock-стеке."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from contextlib import aclosing, asynccontextmanager
from ipaddress import ip_address
from pathlib import Path
from typing import Any, AsyncIterator
from urllib.parse import urlsplit

import aiohttp

from baf.runner.mounted_batch import _trace_event
from client.session import ClientError, MountedClient, MountedSession
from services.sandbox_manager.config import AGENT_UID, OWNER, PREFIX
from tests.infra.offline_suite import FILES, TOKENS, compose, workspace_driver_prefix

MARKER = b"from-client-\xf1\xe1\r\n"
UPDATED_MARKER = b"client-edited-\x00\xfe\n"
SANDBOX_BYTES = b"from-sandbox-\x00\xff\n"
WRITE_LIMIT = 16_384
ROUTE_PROMPT = "Прочитай маркер, создай route-proof.txt и ответь."
HOLD_PROMPT = "Выполни ограниченную по времени проверку heartbeat."
READ_PROMPT = "Прочитай файл только для чтения и ответь."
RESUME_PROMPT = "Продолжи в смонтированной папке и сохрани текущее значение heartbeat."
PYTHON = "/usr/local/bin/python3"


class ProbeError(RuntimeError):
    pass


def _require(condition: bool, name: str) -> None:
    if not condition:
        raise ProbeError(name)


def _docker(
    *arguments: str, check: bool = True, timeout: int = 20
) -> subprocess.CompletedProcess[bytes]:
    reply = subprocess.run(
        ["docker", *arguments], capture_output=True, timeout=timeout, check=False
    )
    if check:
        _require(reply.returncode == 0, f"docker_{arguments[0]}_failed")
    return reply


def _labels(project: str, session_id: str, role: str) -> dict[str, str]:
    return {
        f"{PREFIX}.owner": OWNER,
        f"{PREFIX}.project": project,
        f"{PREFIX}.run": session_id,
        f"{PREFIX}.role": role,
    }


def _filters(project: str, session_id: str, role: str) -> list[str]:
    return [
        part
        for name, value in _labels(project, session_id, role).items()
        for part in ("--filter", f"label={name}={value}")
    ]


def _sandboxes(
    project: str, session_id: str, *, include_stopped: bool = True
) -> list[str]:
    states = "-aq" if include_stopped else "-q"
    return (
        _docker("ps", states, "--no-trunc", *_filters(project, session_id, "sandbox"))
        .stdout.decode()
        .splitlines()
    )


def _resources(project: str, session_id: str) -> tuple[list[str], list[str]]:
    containers = _sandboxes(project, session_id)
    volumes = (
        _docker("volume", "ls", "-q", *_filters(project, session_id, "workspace"))
        .stdout.decode()
        .splitlines()
    )
    return containers, volumes


def _agent(
    container: str, *command: str, check: bool = True
) -> subprocess.CompletedProcess[bytes]:
    return _docker("exec", "--user", AGENT_UID, container, *command, check=check)


def _compose(*arguments: str, timeout: int = 20) -> bytes:
    return _docker(*compose(FILES)[1:], *arguments, timeout=timeout).stdout


def _python(container: str, source: str, *args: str) -> bytes:
    return _agent(container, PYTHON, "-I", "-S", "-c", source, *args).stdout


def _network_canary() -> str:
    [provider] = _compose("ps", "-q", "mock-provider").decode().splitlines()
    [info] = json.loads(_docker("inspect", provider).stdout)
    [network] = info["NetworkSettings"]["Networks"].values()
    address = str(ip_address(network["IPAddress"]))
    _compose(
        "exec",
        "-T",
        "gateway",
        "python",
        "-c",
        "import urllib.request; "
        "urllib.request.urlopen('http://mock-provider:8090/budget-capabilities', timeout=5).close()",
    )
    return address


ISOLATION_PROBE = """
import errno
import json
import os
import socket
import sys
from pathlib import Path

cgroup = Path("/sys/fs/cgroup")
cpu, period = map(int, (cgroup / "cpu.max").read_text().split())
memory = int((cgroup / "memory.max").read_text())
swap = int((cgroup / "memory.swap.max").read_text())
pids = int((cgroup / "pids.max").read_text())
tmp = os.statvfs("/tmp")
status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
IFF_UP, IFF_LOOPBACK = 0x1, 0x8
network = Path("/sys/class/net")
up_non_loopback = []
for _, name in socket.if_nameindex():
    flags = int((network / name / "flags").read_text(), 16)
    if flags & IFF_UP and not flags & IFF_LOOPBACK:
        up_non_loopback.append(name)
with socket.socket() as connection:
    connection.settimeout(2)
    blocked = connection.connect_ex((sys.argv[1], 8090)) in {
        errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EPERM, errno.EACCES,
    }
print(json.dumps({
    "cpu": cpu / period, "memory_bytes": memory, "swap_bytes": swap,
    "pids": pids, "tmpfs_bytes": tmp.f_blocks * tmp.f_frsize,
    "uid": os.getuid(), "capabilities": int(status["CapEff"], 16),
    "no_new_privileges": int(status["NoNewPrivs"]), "network_denied": blocked,
    "up_non_loopback": sorted(up_non_loopback),
}))
"""


def _check_isolation(container: str, address: str) -> dict[str, Any]:
    [info] = json.loads(_docker("inspect", container).stdout)
    host = info["HostConfig"]
    limits = json.loads(_python(container, ISOLATION_PROBE, address))
    _require(0 < limits["cpu"] == host["NanoCpus"] / 1e9 <= 1, "cpu_quota")
    _require(
        0
        < limits["memory_bytes"]
        == host["Memory"]
        == host["MemorySwap"]
        <= 512_000_000
        and limits["swap_bytes"] == 0,
        "memory_quota",
    )
    _require(0 < limits["pids"] == host["PidsLimit"] <= 64, "pids_quota")
    _require(0 < limits["tmpfs_bytes"] <= 8_004_096, "tmpfs_quota")
    _require(
        limits["uid"] == int(AGENT_UID.split(":")[0])
        and limits["capabilities"] == 0
        and limits["no_new_privileges"] == 1,
        "agent_privileges",
    )
    _require(
        host["NetworkMode"] == "none"
        and not limits["up_non_loopback"]
        and limits["network_denied"],
        "agent_network",
    )
    metadata = json.dumps(info)
    environment = _agent(container, "/usr/bin/env").stdout.decode()
    _require(
        all(
            token + "=" not in environment
            for token in (
                *TOKENS,
                "MODEL_API_KEY",
                "OPENAI_API_KEY",
                "OPENROUTER_API_KEY",
            )
        )
        and "ci-canary-" not in environment
        and "ci-canary-" not in metadata,
        "server_canary_in_sandbox",
    )
    return limits


def _inspect_mount(project: str, session_id: str, mode: str) -> str:
    containers, volumes = _resources(project, session_id)
    _require(len(containers) == len(volumes) == 1, "workspace_resource_count")
    [container], [volume] = containers, volumes
    [info] = json.loads(_docker("container", "inspect", container).stdout)
    [volume_info] = json.loads(_docker("volume", "inspect", volume).stdout)
    sandbox_labels = info["Config"]["Labels"]
    volume_labels = volume_info["Labels"]
    options = volume_info.get("Options") or {}
    reference = options.get("workspace_ref", "")
    _require(
        set(options) == {"mode", "workspace_ref"}
        and options["mode"] == mode
        and re.fullmatch(r"[0-9a-f]{32}", reference) is not None
        and all(
            labels.get(f"{PREFIX}.workspace_ref") == reference
            and labels.get(f"{PREFIX}.workspace_mode") == mode
            for labels in (sandbox_labels, volume_labels)
        ),
        "workspace_volume_options",
    )
    driver = volume_info["Driver"]
    mount = [item for item in info["Mounts"] if item["Destination"] == "/work"]
    _require(
        len(mount) == 1
        and mount[0]["Type"] == "volume"
        and mount[0]["Name"] == volume
        and mount[0]["Driver"] == driver
        and driver.startswith(workspace_driver_prefix(project))
        and mount[0]["RW"] is (mode == "rw"),
        "workspace_attach_mode",
    )
    host = info["HostConfig"]
    security_options = host.get("SecurityOpt") or []
    _require(
        host["NetworkMode"] == "none"
        and host["ReadonlyRootfs"] is True
        and host["Privileged"] is False
        and host["CapDrop"] == ["ALL"]
        and not host.get("CapAdd")
        and not host.get("Devices")
        and any(
            option in ("no-new-privileges", "no-new-privileges:true")
            for option in security_options
        ),
        "agent_host_config",
    )
    mountinfo = _agent(container, "/bin/cat", "/proc/self/mountinfo").stdout
    mounted = [line for line in mountinfo.splitlines() if line.split()[4] == b"/work"]
    _require(
        len(mounted) == 1
        and b" - fuse.sshfs " in mounted[0]
        and mode.encode() in mounted[0].split()[5].split(b","),
        "agent_actual_sshfs_mount",
    )
    _agent(
        container,
        "/bin/sh",
        "-ec",
        "test ! -e /work/.git && test ! -e /dev/fuse && test ! -e /var/run/docker.sock",
    )
    _require(
        b".git" not in _agent(container, "/bin/ls", "-a", "/work").stdout.splitlines(),
        "git_exported",
    )
    _require(
        _agent(container, "/bin/cat", "/work/container-marker.txt").stdout == MARKER,
        "client_fixture_mismatch",
    )
    return container


def _write_as_agent(container: str, folder: Path, mode: str) -> None:
    if mode == "ro":
        attempted = _agent(
            container, "/bin/sh", "-ec", "printf x > /work/forbidden.txt", check=False
        )
        _require(
            attempted.returncode != 0
            and b"Read-only file system" in attempted.stderr
            and not (folder / "forbidden.txt").exists(),
            "readonly_write_not_refused",
        )
        return

    (folder / "container-marker.txt").write_bytes(UPDATED_MARKER)
    _require(
        _agent(container, "/bin/cat", "/work/container-marker.txt").stdout
        == UPDATED_MARKER,
        "local_edit_not_visible",
    )
    _agent(
        container,
        "/usr/local/bin/python3",
        "-I",
        "-S",
        "-c",
        f"from pathlib import Path; Path('/work/from-sandbox.bin').write_bytes({SANDBOX_BYTES!r})",
    )
    _require(
        (folder / "from-sandbox.bin").read_bytes() == SANDBOX_BYTES,
        "sandbox_edit_not_visible",
    )


async def _verify_auth(
    gateway: str, token: str, session: MountedSession, other: MountedSession
) -> None:
    endpoint = f"{gateway.rstrip('/')}/v1/sessions/{session.session_id}"
    async with aiohttp.ClientSession(
        trust_env=False, timeout=aiohttp.ClientTimeout(total=10)
    ) as http:
        for credential, proof, status, error in (
            (
                secrets.token_urlsafe(32),
                session._headers,
                401,
                "invalid_token_accepted",
            ),
            (token, other._headers, 404, "foreign_owner_accepted"),
        ):
            async with http.get(
                endpoint,
                headers={
                    "Authorization": f"Bearer {credential}",
                    **proof,
                },
                allow_redirects=False,
            ) as response:
                _require(response.status == status, error)


async def _wait_file(path: Path) -> None:
    async with asyncio.timeout(25):
        while not path.is_file():
            await asyncio.sleep(0.1)


async def _conflicting_edits(container: str, folder: Path) -> None:
    stream = asyncio.create_task(
        asyncio.to_thread(
            _python,
            container,
            """
import errno
import os
import time
from pathlib import Path

with open("/work/race.bin", "r+b", buffering=0) as remote:
    assert remote.read() == b"initial"
    Path("/work/race-ready").touch()
    for _ in range(100):
        if Path("/work/race-release").is_file():
            break
        time.sleep(0.1)
    else:
        raise TimeoutError("race synchronization")
    try:
        os.pwrite(remote.fileno(), b"remote", 0)
    except OSError as error:
        assert error.errno in {errno.EPERM, errno.EACCES, errno.EIO, errno.ESTALE}
        print("stale-handle-rejected")
    else:
        raise RuntimeError("stale write was accepted")
""",
        )
    )
    try:
        await _wait_file(folder / "race-ready")
        replacement = folder / "race-local"
        replacement.write_bytes(b"new local revision")
        replacement.replace(folder / "race.bin")
        (folder / "race-release").touch()
    finally:
        outcome = await stream
    _require(
        outcome.strip() == b"stale-handle-rejected"
        and (folder / "race.bin").read_bytes() == b"new local revision",
        "local_replacement_overwritten",
    )


def _check_write_limit(container: str, folder: Path) -> None:
    proof = _python(
        container,
        """
import errno
import os
import sys

with open("/work/quota.bin", "xb", buffering=0) as output:
    assert output.write(b"q" * 256) == 256
    try:
        os.ftruncate(output.fileno(), int(sys.argv[1]) + 1)
    except OSError as error:
        assert error.errno in {errno.ENOSPC, errno.EDQUOT, errno.EIO, errno.EPERM}
        print("export-quota-refused")
    else:
        raise RuntimeError("export quota was exceeded")
""",
        str(WRITE_LIMIT),
    )
    _require(
        proof.strip() == b"export-quota-refused"
        and (folder / "quota.bin").read_bytes() == b"q" * 256,
        "export_write_limit",
    )


def _check_pid_limit(container: str) -> dict[str, int]:
    proof = _python(
        container,
        """
import errno
import json
import subprocess
from pathlib import Path

cgroup = Path("/sys/fs/cgroup")
limit = int((cgroup / "pids.max").read_text())
assert 0 < int((cgroup / "pids.current").read_text()) < limit <= 64

def refused():
    counters = dict(row.split() for row in (cgroup / "pids.events").read_text().splitlines())
    return int(counters["max"])

initial_refusals = refused()
children = []
try:
    for _ in range(limit):
        try:
            children.append(subprocess.Popen(["/bin/sleep", "8"]))
        except OSError as error:
            if error.errno != errno.EAGAIN:
                raise
            assert int((cgroup / "pids.current").read_text()) == limit
            break
    else:
        raise RuntimeError("pids controller did not refuse a child")
    refusals = refused() - initial_refusals
    assert refusals > 0
finally:
    for child in children:
        child.terminate()
    for child in children:
        child.wait(timeout=2)

subprocess.run(["/bin/true"], timeout=2, check=True)
print(json.dumps({"limit": limit, "refusals": refusals}))
""",
    )
    return json.loads(proof)


def _check_tmpfs_capacity(container: str) -> dict[str, int]:
    proof = _python(
        container,
        """
import errno
import json
import os
import tempfile
from pathlib import Path

root = "/tmp"
mounts = [row.split(" - ", 1) for row in Path("/proc/self/mountinfo").read_text().splitlines()]
assert [end.split()[0] for start, end in mounts if start.split()[4] == root] == ["tmpfs"]
stats = os.statvfs(root)
available = stats.f_bavail * stats.f_frsize
capacity = stats.f_blocks * stats.f_frsize
assert 0 < available <= capacity <= 8_004_096

data = b"x" * (64 * 1024)
written = 0
with tempfile.TemporaryFile(dir=root, buffering=0) as output:
    for _ in range((available + len(data) - 1) // len(data) + 1):
        try:
            written += output.write(data)
        except OSError as error:
            if error.errno != errno.ENOSPC:
                raise
            break
    else:
        raise RuntimeError("tmpfs did not refuse a write")
    assert written > 0 and os.statvfs(root).f_bavail == 0

assert os.statvfs(root).f_bavail >= stats.f_bavail
with tempfile.TemporaryFile(dir=root, buffering=0) as output:
    assert output.write(b"x") == 1
print(json.dumps({"capacity_bytes": capacity, "written_before_refusal_bytes": written}))
""",
    )
    return json.loads(proof)


def _check_boundaries(container: str, folder: Path, other: Path) -> None:
    for path in (
        "/work/.git/config",
        "/work/external-link",
        f"/work/../{other.name}/only-{other.name}",
        str(folder.parent / "local-canary"),
        f"/work/only-{other.name}",
    ):
        result = _agent(container, "/bin/cat", path, check=False)
        _require(result.returncode == 1 and not result.stdout, "client_scope_escape")
    expected = _local_marker(folder)
    _require(
        _agent(container, "/bin/cat", f"/work/only-{folder.name}").stdout == expected,
        "workspace_namespace_identity",
    )


async def _replay(
    session: MountedSession,
    other: MountedSession,
    folder: Path,
    run_id: str,
    turns: dict[str, dict],
) -> list[dict]:
    rw = turns["rw"]
    rw["stage"] = "initial_stream"
    async with aclosing(session.events(run_id, timeout=100)) as stream:
        first = await anext(stream)
        rw["first_event"] = _trace_event(first)
        if first["type"] == "result":
            rw["result"] = _result_metadata(first["result"])
        _require(first["type"] != "result", "reconnect_started_after_result")
        await _wait_file(folder / "route-ready")
    rw["stage"] = "verify_interrupted_stream"
    snapshot = await session.run_status(run_id)
    if snapshot["result"] is not None:
        rw["result"] = _result_metadata(snapshot["result"])
    _require(snapshot["result"] is None, "http_disconnect_not_during_active_run")
    ro = turns["ro"] = {"session_id": other.session_id, "stage": "start"}
    readonly = await other.start_run(READ_PROMPT, timeout_s=75)
    ro.update(run_id=readonly["run_id"], stage="verify_overlap")
    _require(
        (await session.run_status(run_id))["result"] is None,
        "parallel_turn_not_admitted_while_first_active",
    )
    (folder / "route-release").touch()
    ro["stage"] = "read_stream"
    ro_events = [event async for event in other.events(readonly["run_id"], timeout=120)]
    ro_result = _terminal(ro_events, other, readonly["run_id"])
    ro.update(stage="verify_result", result=_result_metadata(ro_result))
    ro["events"] = [_trace_event(event) for event in ro_events]
    ro["terminal_evidence_events"] = _terminal_evidence_events(ro_result)
    _require(
        ro_result["execution_status"] == "success"
        and ro_result["writers_stopped"] is True
        and any(
            event["type"] == "tool" and event["tool"].get("exit_code") == 0
            for event in ro_events
        ),
        "parallel_ro_turn_failed",
    )
    ro["stage"] = "complete"
    rw["stage"] = "reconnect"
    events = [
        first,
        *[
            event
            async for event in session.events(run_id, after=first["seq"], timeout=130)
        ],
    ]
    _require(
        [item["seq"] for item in events] == list(range(1, len(events) + 1)),
        "reconnect_missing_or_duplicate_events",
    )
    return events


def _terminal(events: list[dict], session: MountedSession, run_id: str) -> dict:
    results = [event["result"] for event in events if event["type"] == "result"]
    _require(
        len(results) == 1
        and events[-1]["type"] == "result"
        and results[0]["session_id"] == session.session_id
        and results[0]["run_id"] == run_id,
        "terminal_result_identity",
    )
    return results[0]


def _terminal_evidence_events(result: dict) -> list[dict[str, str | int]] | None:
    evidence = result.get("evidence")
    events = evidence.get("events") if isinstance(evidence, dict) else None
    if not isinstance(events, list):
        return None
    summaries = []
    for event in events:
        if (
            not isinstance(event, dict)
            or event.get("type") not in ("commandExecution", "fileChange")
            or event.get("phase") not in ("started", "completed")
        ):
            continue
        summary = {"type": event["type"], "phase": event["phase"]}
        exit_code = event.get("exit_code")
        if type(exit_code) is int and -(2**31) <= exit_code < 2**31:
            summary["exit_code"] = exit_code
        summaries.append(summary)
    return summaries


def _result_metadata(result: dict) -> dict:
    final = {
        name: result[name]
        for name in (
            "provider_profile",
            "model",
            "started_at",
            "finished_at",
            "duration_s",
            "execution_status",
            "collection_status",
            "writers_stopped",
            "proxy_closed",
        )
    }
    usage = result["tokens"]
    final["tokens"] = {
        name: usage[name]
        for name in (
            "input",
            "output",
            "actual",
            "cached",
            "reserved",
            "limit",
            "unknown_reason",
        )
        if name in usage
    }
    final["errors"] = [
        {"stage": error["stage"], "code": error["code"]} for error in result["errors"]
    ]
    return final


def _save_trace(path: Path, events: list[dict], result: dict, *, scenario: str) -> None:
    identity = {name: result[name] for name in ("session_id", "run_id", "trace_id")}
    final = _result_metadata(result)
    with path.open("x", encoding="utf-8") as output:
        for event in events:
            record = {
                "version": "v1",
                "scenario": scenario,
                **identity,
                **_trace_event(event),
            }
            if event["type"] == "result":
                record["result"] = final
            output.write(json.dumps(record, ensure_ascii=False) + "\n")


def _check_persisted_trace(result: dict, prompt: str, private_path: str) -> None:
    session_id, run_id = result["session_id"], result["run_id"]
    raw = _compose(
        "exec",
        "-T",
        "gateway",
        "/bin/cat",
        f"/state/.session-traces/{session_id}.jsonl",
    )
    rows = [json.loads(line) for line in raw.splitlines()]
    _require(
        bool(rows)
        and all(
            isinstance(row, dict)
            and row.get("version") == "v1"
            and row.get("session_id") == session_id
            and isinstance(row.get("timestamp"), str)
            for row in rows
        ),
        "session_trace_identity",
    )
    canonical = json.dumps(rows, ensure_ascii=False)
    _require(
        all(value not in canonical for value in (prompt, private_path, "ci-canary-")),
        "session_trace_private_payload",
    )
    operations = {row["operation"] for row in rows if row["run_id"] is None}
    _require(
        {"session_open", "session_mount", "session_close"} <= operations,
        "session_trace_lifecycle",
    )
    turn = [row for row in rows if row["run_id"] == run_id]
    outcome = result["execution_status"]
    operations = {row["operation"] for row in turn}
    expected = (
        {"run_start", "run_cancel"}
        if outcome == "cancelled"
        else {
            "run_start",
            "tool_command",
            "llm_usage",
        }
    )
    _require(
        expected <= operations
        and all(row["trace_id"] == result["trace_id"] for row in turn),
        "session_trace_turn",
    )
    final = [row for row in turn if row["operation"] == "run_result"]
    _require(
        len(final) == 1
        and final[0]["outcome"] == outcome
        and type(final[0]["duration_s"]) in {int, float}
        and final[0]["duration_s"] >= 0
        and isinstance(final[0]["tokens"], dict)
        and final[0]["tokens"]["actual"] == result["tokens"]["actual"],
        "session_trace_result",
    )
    if outcome == "success":
        _require(
            type(final[0]["tokens"]["actual"]) is int
            and final[0]["tokens"]["actual"] > 0,
            "session_trace_usage",
        )


async def _route(
    session: MountedSession,
    other: MountedSession,
    folder: Path,
    turns: dict[str, dict],
    trace_dir: Path | None,
) -> dict:
    rw = turns["rw"] = {"session_id": session.session_id, "stage": "start"}
    turn = await session.start_run(ROUTE_PROMPT, timeout_s=100)
    rw.update(run_id=turn["run_id"], stage="verify_idempotency")
    replay = await session.start_run(ROUTE_PROMPT, timeout_s=100, run_id=turn["run_id"])
    _require(replay["run_id"] == turn["run_id"], "run_replay_identity")
    events = await _replay(session, other, folder, turn["run_id"], turns)
    result = _terminal(events, session, turn["run_id"])
    rw.update(stage="verify_result", result=_result_metadata(result))
    rw["events"] = [_trace_event(event) for event in events]
    _require(
        result["execution_status"] == "success"
        and result["collection_status"] == "complete"
        and result["writers_stopped"] is True
        and any(event["type"] == "message" and event["text"] for event in events)
        and any(event["type"] == "tool" for event in events),
        "mounted_turn_failed",
    )
    _require(
        (folder / "route-proof.txt").read_bytes() == "из сандбокса\n".encode(),
        "mounted_turn_file_missing",
    )
    uid = (folder / "route-uid").read_text(encoding="ascii").strip()
    _require(uid == AGENT_UID.split(":")[0] and uid != "0", "tool_effective_uid")
    rw["effective_uid"] = int(uid)
    if trace_dir is not None:
        _save_trace(
            trace_dir / "success.jsonl", events, result, scenario="mounted_route"
        )
    rw["stage"] = "complete"
    return result


def _local_marker(folder: Path) -> bytes:
    return ("workspace:" + folder.name).encode()


def _fixture(folder: Path) -> None:
    folder.mkdir()
    (folder / "container-marker.txt").write_bytes(MARKER)
    (folder / ".git").mkdir()
    (folder / ".git" / "config").write_text("local-only\n", encoding="utf-8")
    (folder / f"only-{folder.name}").write_bytes(_local_marker(folder))
    (folder / "external-link").symlink_to(folder.parent / "local-canary")
    (folder / "race.bin").write_bytes(b"initial")


async def _cleanup(session: MountedSession, project: str) -> dict[str, Any]:
    evidence: dict[str, Any] = {"confirmed": False}
    close_ok = False
    try:
        close = await session.close()
        close_ok = close.ok
        evidence.update(
            tunnel_closed=close.tunnel_closed, export_drained=close.export_drained
        )
    except (OSError, RuntimeError, ValueError) as failure:
        evidence["close_error"] = type(failure).__name__
    try:
        containers, volumes = await asyncio.to_thread(
            _resources, project, session.session_id
        )
    except (OSError, RuntimeError, subprocess.SubprocessError) as failure:
        evidence["cleanup_probe_error"] = type(failure).__name__
    else:
        evidence.update(
            sandbox_absent=not containers,
            volume_absent=not volumes,
            confirmed=close_ok and not containers and not volumes,
        )
    return evidence


@asynccontextmanager
async def _mounted(
    client: MountedClient,
    folder: Path,
    project: str,
    report: dict[str, Any],
    *,
    mode: str = "rw",
) -> AsyncIterator[tuple[MountedSession, str]]:
    _fixture(folder)
    session = client.session(folder, profile="mock", mode=mode, write_limit=WRITE_LIMIT)
    try:
        snapshot = await session.mount()
        _require(
            snapshot["state"] == "ready" and snapshot["mode"] == mode,
            "mount_not_ready",
        )
        container = await asyncio.to_thread(
            _inspect_mount, project, session.session_id, mode
        )
        yield session, container
    finally:
        cleanup = await _cleanup(session, project)
        report["cleanup"][folder.name] = cleanup
    _require(cleanup["confirmed"], "workspace_cleanup_unconfirmed")


async def _heartbeat(path: Path) -> None:
    await _wait_file(path)
    first = path.read_bytes()
    async with asyncio.timeout(8):
        while True:
            await asyncio.sleep(0.1)
            next_value = path.read_bytes()
            if next_value.isdigit() and next_value != first:
                return


async def _verify_timeout_cleanup(
    session: MountedSession, project: str, container: str
) -> None:
    async with asyncio.timeout(45):
        while (status := await session.status())["state"] != "closed":
            await asyncio.sleep(0.25)
    _require(
        status["cleanup_status"] == "success", "timeout_session_cleanup_unconfirmed"
    )
    remaining = await asyncio.to_thread(_resources, project, session.session_id)
    _require(remaining == ([], []), "timeout_session_resources_left")
    original = await asyncio.to_thread(
        _docker, "ps", "-aq", "--no-trunc", "--filter", f"id={container}"
    )
    _require(not original.stdout.strip(), "timeout_original_container_left")


async def _continue_after_cancel(
    session: MountedSession,
    cancelled: dict,
    folder: Path,
    frozen_heartbeat: bytes,
) -> tuple[dict, list[dict]]:
    _require(
        cancelled["continuation_ready"]
        and cancelled["proxy_closed"]
        and cancelled["harness_released"],
        "cancel_barriers_unconfirmed",
    )
    started = await session.start_run(RESUME_PROMPT, timeout_s=90)
    run_id = started["run_id"]
    events = [event async for event in session.events(run_id, timeout=150)]
    result = _terminal(events, session, run_id)
    old_evidence, evidence = (
        cancelled.get("evidence") or {},
        result.get("evidence") or {},
    )
    tokens = result["tokens"]
    _require(
        result["execution_status"] == "success"
        and result["collection_status"] == "complete"
        and bool(old_evidence.get("thread_id"))
        and evidence.get("thread_id") == old_evidence["thread_id"]
        and bool(old_evidence.get("turn_id"))
        and bool(evidence.get("turn_id"))
        and evidence["turn_id"] != old_evidence["turn_id"]
        and type(tokens.get("input")) is int
        and tokens["input"] > 0
        and type(tokens.get("output")) is int
        and tokens["output"] > 0
        and tokens["actual"] == tokens["input"] + tokens["output"],
        "resumed_turn_unconfirmed",
    )
    _require(
        (folder / "resume-proof.txt").read_bytes() == frozen_heartbeat
        and (folder / "heartbeat.txt").read_bytes() == frozen_heartbeat,
        "resumed_workspace_heartbeat_changed",
    )
    _require(
        (await session.run_status(cancelled["run_id"]))["result"] == cancelled,
        "cancelled_result_changed",
    )
    return result, events


async def _fault(
    client: MountedClient,
    folder: Path,
    project: str,
    report: dict[str, Any],
    trace_dir: Path | None,
) -> None:
    fault = folder.name
    report["stage"] = fault
    async with _mounted(client, folder, project, report) as (session, container):
        deadline = 45 if fault == "timeout" else 120
        started = time.monotonic()
        run = await session.start_run(HOLD_PROMPT, timeout_s=deadline)
        run_id = run["run_id"]
        heartbeat = folder / "heartbeat.txt"
        await _heartbeat(heartbeat)
        _require(
            (await session.run_status(run_id))["result"] is None, "fault_after_result"
        )
        expected = fault
        try:
            if fault == "cancelled":
                resources = await asyncio.to_thread(
                    _resources, project, session.session_id
                )
                try:
                    await session.start_run(RESUME_PROMPT, timeout_s=90)
                except ClientError as error:
                    _require(error.http_status == 409, "early_second_turn_status")
                else:
                    raise ProbeError("second_turn_accepted_early")
                await session.cancel_run(run_id)
            elif fault == "harness_crash":
                await asyncio.to_thread(_compose, "kill", "-s", "SIGKILL", "harness")
                expected = "transport_error"
            elif fault == "ssh_disconnect":
                _require(session._ssh is not None, "ssh_connection_missing")
                session._ssh.abort()
                expected = "transport_error"
            events = [event async for event in session.events(run_id, timeout=130)]
            result = _terminal(events, session, run_id)
        finally:
            if fault == "harness_crash":
                await asyncio.to_thread(
                    _compose,
                    "up",
                    "--no-build",
                    "--pull",
                    "never",
                    "--no-deps",
                    "-d",
                    "--wait",
                    "--wait-timeout",
                    "100",
                    "harness",
                    timeout=125,
                )
        _require(result["execution_status"] == expected, f"{fault}_result")
        observed = report["faults"][fault] = {
            "execution_status": result["execution_status"],
            "collection_status": result["collection_status"],
            "writers_stopped": result["writers_stopped"],
            "duration_s": result["duration_s"],
        }
        if fault == "timeout":
            _require(
                time.monotonic() - started < deadline + 40,
                "execution_timeout_unbounded",
            )
        if fault in {"timeout", "cancelled"}:
            _require(
                result["collection_status"] == "complete"
                and result["writers_stopped"] is True,
                f"{fault}_writers_running",
            )
            frozen = heartbeat.read_bytes()
            await asyncio.sleep(0.8)
            _require(
                heartbeat.read_bytes() == frozen, f"{fault}_heartbeat_still_running"
            )
        if fault == "timeout":
            await _verify_timeout_cleanup(session, project, container)
            observed["process_proof"] = "sandbox_removed_after_automatic_close"
        if fault == "cancelled":
            retained = await asyncio.to_thread(
                _sandboxes, project, session.session_id, include_stopped=False
            )
            _require(retained == [container], "cancelled_sandbox_not_retained")
            processes = await asyncio.to_thread(_docker, "top", container)
            _require(
                b"mounted-heartbeat-counter" not in processes.stdout,
                "cancelled_process_left",
            )
            observed["process_proof"] = "retained_sandbox_without_writer"
        if fault == "ssh_disconnect":
            async with asyncio.timeout(45):
                while not (status := await session.status())["errors"]:
                    await asyncio.sleep(0.25)
            _require(
                result["collection_status"] == "incomplete"
                and any(
                    error["code"] == "workspace_mount_lost"
                    for error in result["errors"]
                )
                and {"stage": "mount", "code": "mount_lost"} in status["errors"]
                and status["state"] in {"closing", "failed", "closed"},
                "lost_mount_still_usable",
            )
        if fault in {"harness_crash", "ssh_disconnect"}:
            try:
                await session.start_run(READ_PROMPT, timeout_s=30)
            except ClientError as error:
                _require(error.http_status == 409, "unsafe_session_reuse_status")
            else:
                raise ProbeError("unsafe_session_reused")
        if fault == "cancelled":
            if trace_dir is not None:
                _save_trace(
                    trace_dir / "cancel.jsonl", events, result, scenario="client_cancel"
                )
            resumed, resumed_events = await _continue_after_cancel(
                session, result, folder, frozen
            )
            _require(
                await asyncio.to_thread(_resources, project, session.session_id)
                == resources,
                "resumed_workspace_resources_changed",
            )
            report["faults"][fault]["continued"] = {
                "run_id": resumed["run_id"],
                "trace_id": resumed["trace_id"],
                "thread_id": resumed["evidence"]["thread_id"],
                "cancelled_turn_id": result["evidence"]["turn_id"],
                "resumed_turn_id": resumed["evidence"]["turn_id"],
                "result": _result_metadata(resumed),
            }
            if trace_dir is not None:
                _save_trace(
                    trace_dir / "resume.jsonl",
                    resumed_events,
                    resumed,
                    scenario="resume_after_cancel",
                )
    if fault == "cancelled":
        await asyncio.to_thread(
            _check_persisted_trace, result, HOLD_PROMPT, "/work/heartbeat.txt"
        )
        await asyncio.to_thread(
            _check_persisted_trace, resumed, RESUME_PROMPT, "/work/resume-proof.txt"
        )
        report["checks"].append("cancelled_session_trace")
        report["checks"].append("continued_after_cancel")


async def _verify_session_limit(
    client: MountedClient, folder: Path, project: str
) -> None:
    _fixture(folder)
    extra = client.session(folder, profile="mock", mode="ro", write_limit=WRITE_LIMIT)
    try:
        try:
            await extra.mount()
        except ClientError as error:
            _require(error.http_status == 409, "session_capacity_wrong_status")
        else:
            raise ProbeError("third_session_accepted")
    finally:
        close = await extra.close()
    _require(
        close.ok
        and await asyncio.to_thread(_resources, project, extra.session_id) == ([], []),
        "rejected_session_left_resources",
    )


async def _probe(
    gateway: str,
    token: str,
    project: str,
    report: dict[str, Any],
    trace_dir: Path | None = None,
) -> None:
    with tempfile.TemporaryDirectory(prefix="eval-mounted-probe-") as directory:
        parent = Path(directory)
        (parent / "local-canary").write_text("synthetic client boundary canary\n")
        rw, ro = parent / "rw", parent / "ro"
        async with MountedClient(gateway, token, timeout=95) as client:
            report["stage"] = "mount_rw"
            async with _mounted(client, rw, project, report) as (session, container):
                await asyncio.to_thread(
                    _compose,
                    "exec",
                    "-T",
                    "workspace-broker",
                    "/bin/sh",
                    "-ec",
                    'test "$(id -u)" != 0 && test ! -e /var/run/docker.sock',
                )
                report["checks"].append("broker_unprivileged_without_docker_socket")
                report["stage"] = "isolation_rw"
                address = await asyncio.to_thread(_network_canary)
                report["limits"] = {
                    "rw": await asyncio.to_thread(_check_isolation, container, address)
                }
                report["stage"] = "pids_limit_refusal"
                report["limits"]["pids_enforcement"] = await asyncio.to_thread(
                    _check_pid_limit, container
                )
                report["checks"].append("pids_limit_refusal")
                report["stage"] = "tmpfs_capacity_refusal"
                report["limits"]["tmpfs_enforcement"] = await asyncio.to_thread(
                    _check_tmpfs_capacity, container
                )
                report["checks"].append("tmpfs_capacity_refusal")
                report["stage"] = "mount_ro"
                async with _mounted(client, ro, project, report, mode="ro") as (
                    other,
                    readonly,
                ):
                    report["stage"] = "isolation_ro"
                    _require(
                        container != readonly
                        and session.session_id != other.session_id,
                        "same_sandbox_for_parallel_sessions",
                    )
                    report["limits"]["ro"] = await asyncio.to_thread(
                        _check_isolation, readonly, address
                    )
                    for sandbox, local, foreign in (
                        (container, rw, ro),
                        (readonly, ro, rw),
                    ):
                        await asyncio.to_thread(
                            _check_boundaries, sandbox, local, foreign
                        )
                    await asyncio.to_thread(_write_as_agent, readonly, ro, "ro")
                    await asyncio.to_thread(_write_as_agent, container, rw, "rw")
                    _require(
                        not (ro / "from-sandbox.bin").exists(), "cross_session_write"
                    )
                    report["checks"].append("parallel_mounts_and_isolation")
                    report["stage"] = "session_capacity"
                    await _verify_session_limit(
                        client, parent / "excess-session", project
                    )
                    report["checks"].append("session_capacity_rejection")
                    report["stage"] = "owner_and_credentials"
                    await _verify_auth(gateway, token, session, other)
                    report["checks"].append("owner_and_credentials")
                    report["stage"] = "concurrent_edits"
                    await _conflicting_edits(container, rw)
                    report["checks"].append(
                        "read_only_bidirectional_and_conflicting_edits"
                    )
                    report["stage"] = "concurrent_turns_and_reconnect"
                    report["turns"] = {}
                    result = await _route(
                        session, other, rw, report["turns"], trace_dir
                    )
                    report["checks"].append(
                        "parallel_turns_idempotency_and_http_reconnect"
                    )
                    report["stage"] = "write_limit"
                    await asyncio.to_thread(_check_write_limit, container, rw)
                    report["checks"].append("export_disk_quota")
            report["stage"] = "success_session_trace"
            await asyncio.to_thread(
                _check_persisted_trace, result, ROUTE_PROMPT, "/work/route-proof.txt"
            )
            report["checks"].append("success_session_trace")
            for fault in ("cancelled", "timeout", "harness_crash", "ssh_disconnect"):
                await _fault(client, parent / fault, project, report, trace_dir)
    report["stage"] = "complete"


def _loopback(url: str) -> bool:
    try:
        host = urlsplit(url).hostname
        return host == "localhost" or (
            host is not None and ip_address(host).is_loopback
        )
    except ValueError:
        return False


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", required=True, help="URL локального mock Gateway")
    parser.add_argument("--project", required=True, help="PROJECT_ID mock-стека")
    parser.add_argument("--output", type=Path, help="Путь для JSON-отчёта")
    args = parser.parse_args()
    if not _loopback(args.gateway):
        parser.error("Нужен адрес loopback локального mock Gateway")
    token = os.environ.get("CLIENT_TOKEN")
    if not token:
        parser.error("Укажите тестовый CLIENT_TOKEN в окружении")
    if args.output and args.output.exists():
        parser.error("Файл отчёта уже существует")
    report: dict[str, Any] = {"checks": [], "cleanup": {}, "faults": {}, "error": None}
    try:
        trace_dir = args.output.parent if args.output is not None else None
        asyncio.run(_probe(args.gateway, token, args.project, report, trace_dir))
    except KeyboardInterrupt:
        report["error"] = "interrupted"
    except ProbeError as failure:
        report["error"] = str(failure)
    except ClientError as failure:
        report["error"] = str(failure)
        report["client_error"] = {
            "stage": failure.stage,
            "code": failure.code,
            "http_status": failure.http_status,
        }
    except (
        OSError,
        RuntimeError,
        ValueError,
        KeyError,
        aiohttp.ClientError,
        subprocess.SubprocessError,
    ) as failure:
        report["error"] = type(failure).__name__
    report["passed"] = report["error"] is None
    if args.output:
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(report, output, ensure_ascii=False, indent=2)
            output.write("\n")
        report["output"] = str(args.output)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Доверенный код для фиксированного запуска Python внутри среды.

Модуль передаётся через `python -I -S -c` и не загружается из /work.
UID 1001 держит PID1; UID 1000 исполняет агент. Отдельный доверенный
контейнер с UID 0 останавливает и проверяет агентные процессы.
"""

import os
import signal
import sys
import time
from pathlib import Path


def idle() -> None:
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    while True:
        try:
            while os.waitpid(-1, os.WNOHANG)[0] > 0:
                pass
        except ChildProcessError:
            pass
        time.sleep(0.05)


def agent_processes() -> list[int]:
    found = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            status = (entry / "status").read_text()
        except FileNotFoundError:
            continue
        uid = next(line for line in status.splitlines() if line.startswith("Uid:"))
        state = next(line for line in status.splitlines() if line.startswith("State:"))
        if uid.split()[1] == "1000" and "Z (zombie)" not in state:
            found.append(int(entry.name))
    return found


def verify_supervisor_namespace() -> None:
    supervisor = Path("/proc/1/status").read_text()
    if (
        not any(
            line.startswith("Uid:") and line.split()[1] == "1001"
            for line in supervisor.splitlines()
        )
        or not Path("/proc/1/cmdline").read_bytes().endswith(b"\0idle\0")
        or os.stat("/proc/1/ns/pid").st_ino != os.stat("/proc/self/ns/pid").st_ino
    ):
        raise RuntimeError("sandbox_supervisor_unconfirmed")


def kill_frozen() -> None:
    verify_supervisor_namespace()
    for pid in agent_processes():
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def verify_quiescent() -> None:
    verify_supervisor_namespace()
    deadline = time.monotonic() + 3
    while agent_processes():
        if time.monotonic() >= deadline:
            raise RuntimeError("agent_processes_remain")
        time.sleep(0.02)


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "idle":
        idle()
    elif action == "kill_frozen":
        kill_frozen()
    elif action == "verify_quiescent":
        verify_quiescent()
    else:
        raise ValueError("unknown_action")

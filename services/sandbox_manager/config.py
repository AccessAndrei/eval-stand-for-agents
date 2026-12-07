"""Малые квоты среды являются частью общего бюджета, а не отдельными 8 ГБ."""

from dataclasses import dataclass
from decimal import Decimal

OWNER = "eval-stand-for-agents"
PREFIX = "io.eval-stand"
PYTHON = "/usr/local/bin/python3"
CODEX = "/usr/local/bin/codex"
AGENT_UID = "1000:1000"
SUPERVISOR_UID = "1001:1001"
DEFAULT_SANDBOX_NANO_CPUS = 120_000_000
_MAX_SANDBOX_NANO_CPUS = 1_000_000_000
_COLLECTOR_CPUS = "0.10"

_ISOLATION_ARGS = (
    "--network",
    "none",
    "--ipc",
    "none",
    "--read-only",
    "--cap-drop",
    "ALL",
)


@dataclass(frozen=True)
class Limits:
    nano_cpus: int = DEFAULT_SANDBOX_NANO_CPUS
    memory: int = 384_000_000
    temporary: int = 8_000_000
    pids: int = 64
    collector_memory: int = 64_000_000

    def __post_init__(self) -> None:
        if (
            type(self.nano_cpus) is not int
            or not DEFAULT_SANDBOX_NANO_CPUS <= self.nano_cpus <= _MAX_SANDBOX_NANO_CPUS
            # CFS с периодом 100 мс выражает квоту целыми микросекундами.
            or self.nano_cpus % 10_000
            or not 0 < self.memory <= 384_000_000
        ):
            raise ValueError("invalid_resource_limits")
        if min(self.temporary, self.pids) <= 0:
            raise ValueError("invalid_resource_limits")
        if not 0 < self.collector_memory < self.memory:
            raise ValueError("invalid_collector_budget")
        if self.temporary >= self.memory - self.collector_memory:
            raise ValueError("tmpfs_exceeds_sandbox_budget")

    def docker_args(self) -> list[str]:
        return [
            *_ISOLATION_ARGS,
            "--security-opt",
            "no-new-privileges",
            "--cpus",
            str(Decimal(self.nano_cpus).scaleb(-9).normalize()),
            "--memory",
            str(self.memory - self.collector_memory),
            "--memory-swap",
            str(self.memory - self.collector_memory),
            "--pids-limit",
            str(self.pids),
            "--log-driver",
            "none",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,nodev,size={self.temporary},mode=1777",
        ]

    def collector_args(self) -> list[str]:
        return [
            *_ISOLATION_ARGS,
            "--cap-add",
            "KILL",
            "--cap-add",
            "SYS_PTRACE",
            "--cap-add",
            "DAC_READ_SEARCH",
            "--security-opt",
            "no-new-privileges",
            "--cpus",
            _COLLECTOR_CPUS,
            "--memory",
            str(self.collector_memory),
            "--memory-swap",
            str(self.collector_memory),
            "--pids-limit",
            "8",
            "--log-driver",
            "none",
            "--user",
            "0:0",
        ]

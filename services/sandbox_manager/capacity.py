"""Общий допуск SSHFS-сессий и физический резерв журнала менеджера."""

import shutil
from pathlib import Path

from services.common import MOUNTED_SESSION_SLOTS as MOUNTED_SESSION_SLOTS
from services.common.storage import Storage, StorageBudgetExceeded, sync_directory

DOCKER_MIN_FREE_BYTES = 32_000_000
SESSION_RESERVE_BYTES = 262_144
TURN_RESERVE_BYTES = 262_144


class MountedCapacity:
    def __init__(self, state: Path, minimum_free: int) -> None:
        if minimum_free < 0:
            raise ValueError("invalid_docker_storage_floor")
        self.state = state
        self.minimum_free = minimum_free
        self.storage = Storage(state / "reserves", limit=32_000_000_000)

    def require_free(self, size: int = 0) -> None:
        if shutil.disk_usage(self.state).free < self.minimum_free + size:
            raise StorageBudgetExceeded("storage_budget_exceeded")

    def reserve(self, name: str, size: int) -> None:
        self.require_free(size)
        self.storage.reserve(name, size)
        sync_directory(self.storage.root)

    def save(self, name: str, destination: Path, value: object) -> None:
        try:
            self.storage.write_reserved(
                self.storage.root / f"{name}.reserve", destination, value
            )
        except StorageBudgetExceeded as error:
            raise OSError("storage_budget_exceeded") from error

    def release(self, name: str) -> None:
        (self.storage.root / f"{name}.reserve").unlink(missing_ok=True)

    def reclaim(self, retained: set[str]) -> None:
        for path in self.storage.root.glob("*.reserve"):
            if path.stem not in retained:
                path.unlink()

    @staticmethod
    def session(session_id: str) -> str:
        return f"session-{session_id}"

    @staticmethod
    def turn(session_id: str, run_id: str) -> str:
        return f"turn-{session_id}-{run_id}"

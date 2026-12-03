"""Общая квота журналов Gateway для сессий и их запусков."""

from datetime import UTC, datetime
from pathlib import Path

from services.common.storage import Storage


def now() -> str:
    return datetime.now(UTC).isoformat()


class RunStore:
    def __init__(self, path: Path, limit: int) -> None:
        self.disk = Storage(path, limit)
        self.path = path

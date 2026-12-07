"""Общие ограничения сервисов среды исполнения."""

MOUNTED_SESSION_SLOTS = 2
WORKSPACE_SSH_KEEPALIVE_INTERVAL_S = 10
WORKSPACE_SSH_KEEPALIVE_MISSES = 6


def mounted_session_slots(value: int | str) -> int:
    if isinstance(value, str):
        try:
            value = int(value)
        except ValueError:
            raise ValueError("invalid_mounted_session_slots") from None
    if type(value) is not int or not 1 <= value <= 4:
        raise ValueError("invalid_mounted_session_slots")
    return value

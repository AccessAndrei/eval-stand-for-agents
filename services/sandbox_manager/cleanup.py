"""Очистка при остановленном основном менеджере; только его ресурсы."""

import asyncio

from .server import manager_from_environment


async def cleanup() -> None:
    manager = manager_from_environment()
    await manager.workspace_driver.start_existing()
    await manager.shutdown()


def main() -> int:
    try:
        asyncio.run(cleanup())
    except (OSError, ValueError, RuntimeError, TimeoutError):
        print("Очистка не подтверждена")
        return 2
    print("Очистка подтверждена")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

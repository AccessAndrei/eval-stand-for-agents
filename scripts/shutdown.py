"""Вручную завершить очистку после сбоя, сохранив журналы при ошибке."""

import argparse
import subprocess


def shutdown(files: list[str]) -> int:
    command = ["docker", "compose"]
    for path in files:
        command.extend(["-f", path])
    cleanup = command + [
        "run",
        "--rm",
        "--no-deps",
        "--pull",
        "never",
        "sandbox-manager",
        "python",
        "-m",
        "services.sandbox_manager.cleanup",
    ]
    # Compose останавливает менеджер раньше брокера, пока доступен канал SFTP.
    subprocess.run(command + ["stop"], timeout=420, check=True)
    checked = subprocess.run(cleanup, capture_output=True, timeout=110)
    if checked.returncode:
        print("Очистка не подтверждена. Тома и журнал сохранены.")
        return 2
    subprocess.run(
        command + ["down", "--volumes", "--remove-orphans"],
        check=True,
        timeout=150,
    )
    print("Очистка подтверждена")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose-file", action="append")
    args = parser.parse_args()
    try:
        return shutdown(args.compose_file or [])
    except (OSError, subprocess.SubprocessError):
        print("Остановка не подтверждена. История сохранена.")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

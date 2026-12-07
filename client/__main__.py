"""Headless-запуск одного сообщения через общий клиент v1."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
import sys
from pathlib import Path

from contracts.mounted import VERSION

from .session import (
    DEFAULT_RUN_TIMEOUT_S,
    PARTIAL_WRITE_WARNING,
    ClientError,
    MountedClient,
    collection_warning,
)


def _arguments() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", required=True, help="URL Gateway")
    parser.add_argument("--directory", required=True, type=Path, help="Папка для /work")
    parser.add_argument("--mode", choices=("ro", "rw"), default="rw")
    parser.add_argument("--profile", required=True, help="Профиль модели")
    parser.add_argument("--prompt", required=True, help="Сообщение для агента")
    parser.add_argument(
        "--timeout-s",
        type=int,
        default=DEFAULT_RUN_TIMEOUT_S,
        help="Лимит turn в секундах",
    )
    parser.add_argument("--task-id", help="Идентификатор задачи")
    parser.add_argument("--ssh-host", help="Адрес брокера при отдельных точках входа")
    return parser


def _print_event(value: dict) -> None:
    print(json.dumps(value, ensure_ascii=False), flush=True)


def _print_result(event: dict, mode: str) -> None:
    _print_event(event)
    if warning := collection_warning(event["result"], mode):
        print(warning, file=sys.stderr, flush=True)


async def _main(arguments: argparse.Namespace, token: str) -> int:
    async with MountedClient(
        arguments.gateway, token, ssh_host=arguments.ssh_host
    ) as client:
        session = client.session(
            arguments.directory, profile=arguments.profile, mode=arguments.mode
        )
        result = None
        run_id = None
        cancelled = False
        try:
            mounted = await session.mount()
            _print_event({"type": "session", "session": mounted})
            run_id = secrets.token_hex(16)
            await session.start_run(
                arguments.prompt,
                timeout_s=arguments.timeout_s,
                task_id=arguments.task_id,
                run_id=run_id,
            )
            async for event in session.events(
                run_id, timeout=arguments.timeout_s + client.timeout
            ):
                if event["type"] == "result":
                    result = event["result"]
                    _print_result(event, session.mode)
                else:
                    _print_event(event)
        except asyncio.CancelledError:
            cancelled = True
            raise
        except ClientError as error:
            if error.code == "history_unavailable":
                _print_event(
                    {
                        "type": "history_unavailable",
                        "earliest_seq": error.earliest_seq,
                        "run_status": error.run_status,
                    }
                )
            raise
        finally:
            report = await session.close()
            if report.partial_write:
                print(PARTIAL_WRITE_WARNING, file=sys.stderr, flush=True)
            if cancelled and result is None and run_id is not None:
                try:
                    async with asyncio.timeout(5):
                        status = await session.run_status(run_id)
                except (ClientError, TimeoutError):
                    status = {}
                terminal = status.get("result")
                if (
                    status.get("state") == "terminal"
                    and isinstance(terminal, dict)
                    and type(terminal.get("last_seq")) is int
                ):
                    _print_result(
                        {
                            "version": VERSION,
                            "type": "result",
                            "seq": terminal["last_seq"],
                            "result": terminal,
                        },
                        session.mode,
                    )
                else:
                    _print_event(
                        {
                            "type": "run_outcome_unconfirmed",
                            "session_id": session.session_id,
                            "run_id": run_id,
                        }
                    )
            _print_event(
                {
                    "type": "session_closed",
                    "session_id": session.session_id,
                    "server": report.server,
                    "server_error": report.server_error.code
                    if report.server_error
                    else None,
                    "tunnel_closed": report.tunnel_closed,
                    "export_drained": report.export_drained,
                    "partial_write": report.partial_write,
                    "ok": report.ok,
                }
            )
        return int(
            result is None
            or result.get("execution_status") != "success"
            or not report.ok
        )


def main() -> int:
    parser = _arguments()
    arguments = parser.parse_args()
    token = os.environ.get("CLIENT_TOKEN")
    if not token:
        parser.error("Укажите токен в CLIENT_TOKEN")
    try:
        return asyncio.run(_main(arguments, token))
    except (ClientError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())

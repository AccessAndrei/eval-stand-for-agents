"""Запуск файлов ответа в одноразовом контейнере для доверенного чекера."""

import asyncio
import json
import os
import subprocess
from base64 import b64encode
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypeAlias
from uuid import uuid4

from scripts.build_codex import VERSION
from services.common.processes import read_bounded, stop_group
from services.sandbox_manager.config import AGENT_UID, PYTHON

from .mounted_files import (
    MAX_WORKTREE_BYTES,
    MAX_WORKTREE_FILES,
    export_path,
    read_fixture_tree,
)

JSONValue: TypeAlias = (
    "None | bool | int | float | str | Sequence[JSONValue] | Mapping[str, JSONValue]"
)
IMAGE = f"eval-stand-sandbox:{VERSION}"
CONTAINER_PREFIX = "eval-stand-grader-"
_OUTPUT_BYTES = 65_536
_INPUT_BYTES = 2 * MAX_WORKTREE_BYTES
_CLI_TIMEOUT = 5
_RUN_TIMEOUT = 10

# Только исходный код и входы. Проверки и ожидаемые ответы остаются у вызывающего.
_ENTRYPOINT = """
import contextlib
import json
import sys
from base64 import b64decode
from functools import wraps
from importlib import import_module
from pathlib import Path
import unittest

request = json.load(sys.stdin)
for name, content in request.pop("files").items():
    path = Path(name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b64decode(content, validate=True))
sys.path.append(str(Path.cwd()))

with contextlib.redirect_stdout(sys.stderr):
    if request["kind"] == "function":
        function = getattr(import_module(request["module"]), request["function"])
        result = [function(*args) for args in request["inputs"]]
    else:
        bucket_module = request.get("bucket_module")
        bucket_mutated = False
        if bucket_module:
            module = import_module(bucket_module)
            bucketize = module.bucketize
            bucket_case = request["bucket_case"]

            @wraps(bucketize)
            def mutate_bucketize(*args, **kwargs):
                global bucket_mutated
                values = args[0] if args else kwargs.get("values")
                empty = bucket_case == "empty" and isinstance(values, list) and not values
                negative = bucket_case == "negative" and isinstance(values, list) and any(
                    isinstance(value, int) and value < 0 for value in values
                )
                result = bucketize(*args, **kwargs)
                if empty:
                    bucket_mutated = True
                    return {"0": 1}
                if negative:
                    bucket_mutated = True
                    return {start: count for start, count in result.items()
                            if not start.startswith("-")}
                return result

            module.bucketize = mutate_bucketize
        loader = unittest.TestLoader()
        suite = loader.loadTestsFromName(request["test_module"])
        outcome = unittest.TextTestRunner(stream=sys.stderr).run(suite)
        test_errors = 0
        if request.get("mutant") and not loader.errors:
            test_errors = sum(
                (isinstance(test, unittest.TestCase)
                 and not isinstance(test, unittest.loader._FailedTest))
                or (bucket_mutated and isinstance(test, unittest.suite._ErrorHolder)
                    and test.id().startswith(("setUpClass (", "setUpModule (")))
                for test, _ in outcome.errors
            )
        result = [
            outcome.testsRun - len(outcome.skipped) - len(outcome.expectedFailures),
            len(outcome.failures) + test_errors,
            len(outcome.errors) - test_errors + len(outcome.unexpectedSuccesses)
            + len(loader.errors),
        ]
json.dump(result, sys.stdout, allow_nan=False)
"""


class GraderError(RuntimeError):
    """Сбой инфраструктуры проверки не позволяет вынести вердикт по ответу."""


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _module_path(module: str) -> str:
    if not all(part.isidentifier() for part in module.split(".")):
        raise ValueError("Не задано допустимое имя Python-модуля")
    return module.replace(".", "/") + ".py"


def _docker_cli(
    command: list[str], env: dict[str, str]
) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(
            command,
            env=env,
            capture_output=True,
            stdin=subprocess.DEVNULL,
            timeout=_CLI_TIMEOUT,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise GraderError("Не удалось выполнить команду Docker") from error


def _docker_host() -> str:
    context = _docker_cli(
        ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
        {
            name: os.environ[name]
            for name in (
                "PATH",
                "HOME",
                "DOCKER_CONFIG",
                "DOCKER_HOST",
                "DOCKER_CONTEXT",
            )
            if name in os.environ
        },
    )
    endpoint = context.stdout.decode("utf-8").strip()
    if (
        context.returncode != 0
        or not endpoint.startswith("unix:///")
        or not Path(endpoint.removeprefix("unix://")).is_socket()
    ):
        raise GraderError("Для проверки нужен локальный Docker через Unix-сокет")
    return endpoint


async def _run_bounded(
    command: list[str], env: dict[str, str], payload: bytes
) -> tuple[int, bytes, bool]:
    process = await asyncio.create_subprocess_exec(
        *command,
        env=env,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    assert process.stdin and process.stdout and process.stderr
    readers = asyncio.gather(
        read_bounded(process.stdout, _OUTPUT_BYTES),
        read_bounded(process.stderr, _OUTPUT_BYTES),
    )
    try:
        async with asyncio.timeout(_RUN_TIMEOUT):
            process.stdin.write(payload)
            await process.stdin.drain()
            process.stdin.close()
            (stdout, truncated), (_, excessive_stderr) = await readers
            return await process.wait(), stdout, truncated or excessive_stderr
    finally:
        await stop_group(process, timeout=2)
        readers.cancel()
        await asyncio.gather(readers, return_exceptions=True)


def _execute(payload: bytes) -> tuple[int, bytes, bool]:
    endpoint = _docker_host()
    env = {"PATH": os.environ.get("PATH", os.defpath)}
    name = CONTAINER_PREFIX + uuid4().hex
    # Своя конфигурация исключает передачу proxy env из Docker config оператора.
    with TemporaryDirectory(prefix=CONTAINER_PREFIX) as config:
        docker = ["docker", "--config", config, "--host", endpoint]
        limits = _docker_cli([*docker, "info", "--format", "{{json .}}"], env)
        try:
            info = json.loads(limits.stdout)
        except (ValueError, RecursionError) as error:
            raise GraderError("Не удалось прочитать лимиты Docker") from error
        if (
            limits.returncode != 0
            or not isinstance(info, dict)
            or not all(
                info.get(key) is True
                for key in ("MemoryLimit", "SwapLimit", "CpuCfsQuota", "PidsLimit")
            )
        ):
            raise GraderError("Docker не подтвердил поддержку лимитов проверки")
        command = [
            *docker,
            "run",
            "--rm",
            "--interactive",
            "--name",
            name,
            "--pull=never",
            "--network=none",
            "--ipc=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            f"--user={AGENT_UID}",
            "--cpus=0.1",
            "--memory=64000000",
            "--memory-swap=64000000",
            "--pids-limit=16",
            "--ulimit=core=0:0",
            "--log-driver=none",
            "--tmpfs=/work:rw,noexec,nosuid,nodev,size=4000000,"
            "nr_inodes=8192,uid=1000,gid=1000,mode=0700",
            "--workdir=/work",
            "--entrypoint=/usr/bin/timeout",
            IMAGE,
            "--kill-after=1s",
            "4s",
            PYTHON,
            "-B",
            "-I",
            "-S",
            "-c",
            _ENTRYPOINT,
        ]
        try:
            return asyncio.run(_run_bounded(command, env, payload))
        except (OSError, TimeoutError) as error:
            raise GraderError("Не подтверждено завершение команды Docker") from error
        finally:
            cleanup = _docker_cli([*docker, "rm", "--force", name], env)
            if (
                cleanup.returncode != 0
                and b"no such container" not in cleanup.stderr.lower()
            ):
                raise GraderError("Не подтверждено удаление контейнера проверки")


def _check(
    workdir: Path,
    files: Sequence[str],
    request: Mapping[str, JSONValue],
    matches: Callable[[object], bool],
    *,
    substitute: tuple[str, bytes] | None = None,
    mismatch_reason: str = "Проверка кода не пройдена",
) -> dict[str, bool | str]:
    _, contents = read_fixture_tree(
        workdir, max_bytes=MAX_WORKTREE_BYTES, max_files=MAX_WORKTREE_FILES
    )
    names = [export_path(name).as_posix() for name in files]
    if missing := next((name for name in names if name not in contents), None):
        return {"pass": False, "reason": f"Отсутствует {missing}"}
    if substitute is not None:
        name, content = substitute
        contents[name] = content
    bundle = {name: b64encode(contents[name]).decode("ascii") for name in names}
    payload = _json({**request, "files": bundle}).encode("ascii")
    if len(payload) > _INPUT_BYTES:
        raise ValueError("Данные проверки превышают лимит")

    code, stdout, excess = _execute(payload)
    if code in {125, 126, 127} or code < 0:
        raise GraderError("Не удалось запустить изолированную проверку")
    if code in {124, 137}:
        return {"pass": False, "reason": "Код превысил лимит времени или ресурсов"}
    if excess:
        return {"pass": False, "reason": "Код превысил лимит вывода"}
    if code != 0:
        return {"pass": False, "reason": "Ошибка исполнения Python-кода"}
    try:
        passed = matches(json.loads(stdout))
    except (ValueError, RecursionError):
        passed = False
    return {"pass": passed, "reason": "ok" if passed else mismatch_reason}


def check_function(
    workdir: Path,
    module: str,
    function: str,
    cases: Sequence[tuple[Sequence[JSONValue], JSONValue]],
    *,
    files: Sequence[str] = (),
) -> dict[str, bool | str]:
    """Вызвать функцию с позиционными аргументами и сравнить JSON на хосте."""
    if not cases or not function.isidentifier():
        raise ValueError("Не заданы функция и случаи проверки")
    inputs, expected = zip(*cases, strict=True)
    expected_json = _json(expected)
    if len(expected_json) > _OUTPUT_BYTES:
        raise ValueError("Эталон ответа превышает лимит")
    return _check(
        workdir,
        (_module_path(module), *files),
        {"kind": "function", "module": module, "function": function, "inputs": inputs},
        lambda actual: _json(actual) == expected_json,
    )


def run_unittest(
    workdir: Path,
    module: str,
    test_module: str,
    *,
    files: Sequence[str] = (),
    min_tests: int = 1,
    check_bucket_inputs: bool = False,
    failing_module_source: str | None = None,
) -> dict[str, bool | str]:
    """Выполнить тесты из ответа при добавлении утилиты с тестами."""
    if min_tests < 1:
        raise ValueError("Требуется хотя бы один тест")
    module_path = _module_path(module)
    sources = (module_path, _module_path(test_module), *files)
    request = {"kind": "unittest", "test_module": test_module}

    def tests_match(
        result: object, *, expect_failure: bool, minimum: int = min_tests
    ) -> bool:
        if (
            not isinstance(result, list)
            or len(result) != 3
            or not all(type(count) is int and count >= 0 for count in result)
        ):
            return False
        active, failures, errors = result
        return active >= minimum and errors == 0 and (failures > 0) == expect_failure

    passing = _check(
        workdir,
        sources,
        request,
        lambda actual: tests_match(actual, expect_failure=False),
    )
    if not passing["pass"]:
        return passing

    if check_bucket_inputs:
        for case, description in (
            ("empty", "пустого списка"),
            ("negative", "отрицательных чисел"),
        ):
            mutated = _check(
                workdir,
                sources,
                request
                | {"bucket_module": module, "bucket_case": case, "mutant": True},
                lambda actual: tests_match(actual, expect_failure=True, minimum=0),
                mismatch_reason=f"Тесты не обнаружили ошибку обработки {description}",
            )
            if not mutated["pass"]:
                return mutated

    if failing_module_source is None:
        return passing
    return _check(
        workdir,
        sources,
        request | {"mutant": True},
        lambda actual: tests_match(actual, expect_failure=True),
        substitute=(module_path, failing_module_source.encode("utf-8")),
        mismatch_reason="Тесты не обнаружили ошибку в контрольной реализации",
    )

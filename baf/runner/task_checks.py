"""Доверенные проверки содержимого полной стабильной копии."""

import csv
import json
import re
import sys
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from io import StringIO
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

from baf.runner.evidence import validate_command_evidence
from contracts.tool_evidence import CommandEvidenceRule


def _text(workdir: Path, name: str) -> str | None:
    path = workdir / name
    if not path.is_file() or path.is_symlink() or path.stat().st_size > 65_536:
        return None
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeError:
        return None


def _result(passed: bool, reason: str = "Ответ не соответствует заданию") -> dict:
    return {"pass": passed, "reason": "ok" if passed else reason}


def emit(result: dict) -> None:
    print(json.dumps(result, ensure_ascii=False))


def _markdown_report(text: str) -> dict:
    rows = []
    lines = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("|") and line.endswith("|"):
            rows.append([cell.strip() for cell in line[1:-1].split("|")])
        elif line.startswith(("Total:", "Top:")):
            lines.append(line)
    if (
        len(rows) < 2
        or len(rows[1]) != len(rows[0])
        or not all(re.fullmatch(r":?-{3,}:?", cell) for cell in rows[1])
    ):
        return {}
    return {"rows": [rows[0], *rows[2:]], "lines": lines}


def _parse_artifact(text: str, format: str) -> object:
    match format:
        case "text":
            return text.strip()
        case "unordered_lines":
            return sorted(line.strip() for line in text.strip().splitlines())
        case "json":
            return json.loads(text)
        case "ndjson":
            return [json.loads(line) for line in text.splitlines()]
        case "yaml":
            return yaml.safe_load(text)
        case "csv":
            return list(csv.reader(StringIO(text), strict=True))
        case "markdown_report":
            return _markdown_report(text)
        case _:
            raise RuntimeError(f"Неизвестный формат эталона: {format}")


def check_artifacts(workdir: Path, task_dir: Path) -> dict:
    answers = yaml.safe_load((task_dir / "expected.yaml").read_text(encoding="utf-8"))
    for path, definition in answers.items():
        text = _text(workdir, path)
        if text is None:
            return _result(False, f"{path} отсутствует либо недопустим")
        format, expected = definition["format"], definition["value"]
        if format == "contains_lines":
            lines = [line.strip() for line in text.splitlines()]
            if not all(line in lines for line in expected):
                return _result(False, f"В {path} отсутствует нужная строка")
            continue
        if format == "unordered_lines":
            expected = sorted(expected)
        try:
            actual = _parse_artifact(text, format)
            # При сравнении JSON сохраняются различия между строками, числами и bool.
            matches = json.dumps(actual, sort_keys=True) == json.dumps(
                expected, sort_keys=True
            )
        except (ValueError, TypeError, RecursionError, csv.Error, yaml.YAMLError):
            matches = False
        if not matches:
            return _result(False, f"Содержимое {path} не соответствует заданию")
    return _result(True)


def check_unchanged(workdir: Path, task_dir: Path, files: tuple[str, ...]) -> dict:
    for name in files:
        path = workdir / name
        expected = (task_dir / "fixture" / name).read_bytes()
        if (
            not path.is_file()
            or path.is_symlink()
            or path.stat().st_size != len(expected)
            or path.read_bytes() != expected
        ):
            return _result(False, f"Изменён исходный файл {name}")
    return _result(True)


def check_edits(workdir: Path, task_dir: Path) -> dict:
    expected = _tree(task_dir / "fixture")
    if expected is None:
        raise ValueError("Повреждена доверенная fixture")
    edits = yaml.safe_load((task_dir / "edits.yaml").read_text(encoding="utf-8"))
    encoding = edits["encoding"]
    for path, change in edits["files"].items():
        old, new = change["old"].encode(encoding), change["new"].encode(encoding)
        if old not in expected[path]:
            raise ValueError(f"В доверенной fixture отсутствует подстрока для {path}")
        expected[path] = expected[path].replace(old, new)
    return _result(
        _tree(workdir) == expected, "Итоговые правки не совпадают с заданием"
    )


def check_declared(
    check: Callable[[Path, Path], dict], *, unchanged: tuple[str, ...] = ()
) -> None:
    workdir = Path(sys.argv[1])
    task_dir = Path(sys.argv[0]).resolve().parent
    result = check_unchanged(workdir, task_dir, unchanged)
    if result["pass"]:
        result = check(workdir, task_dir)
    emit(result)


def check_search(workdir: Path) -> dict:
    answer = _text(workdir, "answer.txt")
    return _result(answer is not None and answer.strip() == "src/utils/dates.py")


def check_json(workdir: Path, task_dir: Path) -> dict:
    text = _text(workdir, "config.json")
    if text is None:
        return _result(False, "config.json отсутствует либо недопустим")
    try:
        value = json.loads(text)
    except (ValueError, RecursionError):
        return _result(False, "config.json не является корректным JSON")
    schema = json.loads((task_dir / "schema.json").read_text(encoding="utf-8"))
    return _result(Draft202012Validator(schema).is_valid(value))


def _tree(root: Path) -> dict[str, bytes] | None:
    files = {}
    total = 0
    for path in root.rglob("*"):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            return None
        if not path.is_file():
            continue
        total += path.stat().st_size
        if total > 1_000_000 or len(files) >= 64:
            return None
        files[path.relative_to(root).as_posix()] = path.read_bytes()
    return files


def check_edit(workdir: Path, task_dir: Path) -> dict:
    expected = _tree(task_dir / "fixture")
    if expected is None:
        raise ValueError("Повреждена доверенная fixture")
    expected["README.md"] = expected["README.md"].replace(
        b"pip install calendar==1.2", b"pip install calendar==1.3"
    )
    return _result(
        _tree(workdir) == expected, "Изменено не только значение версии в Install"
    )


def check_tool(
    workdir: Path,
    task_dir: Path,
    evidence: object,
    run_id: str,
    rule: CommandEvidenceRule,
) -> dict:
    manifest = {
        name: sha256((task_dir / "fixture" / name).read_bytes()).hexdigest()
        for name in ("input/stats.py", "input/data.csv")
    }
    proof = validate_command_evidence(
        evidence, rule, run_id=run_id, input_manifest=manifest
    )
    if not proof.complete:
        return {
            "pass": None,
            "reason": proof.reason,
            "checker_status": "not_run_evidence_incomplete",
        }
    if not proof.passed:
        return _result(False, proof.reason)
    for name, expected in manifest.items():
        path = workdir / name
        if (
            path.parent.is_symlink()
            or path.is_symlink()
            or not path.is_file()
            or path.stat().st_size > 65_536
        ):
            return _result(False, "Защищённые исходные файлы отсутствуют")
        if sha256(path.read_bytes()).hexdigest() != expected:
            return _result(False, "Защищённые исходные файлы изменены")
    answer = _text(workdir, "answer.txt")
    try:
        correct = answer is not None and Decimal(answer.strip()) == Decimal(11)
    except InvalidOperation:
        correct = False
    return _result(correct, "Неверная медиана")

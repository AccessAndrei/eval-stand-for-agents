"""Контракты полного курсового набора и собственных задач БАФ."""

import csv
import json
from io import StringIO
from pathlib import Path
from typing import Any

import pytest
import yaml

from baf.runner.catalog import Task, load_dataset
from tests.test_baf_dataset import check, prepare

COURSE = Path("baf/catalog.yaml")
OWN = Path("baf/own.yaml")
ARTIFACT_TASKS = (
    "B1.2",
    "B1.3",
    "B1.4",
    "B2.2",
    "B2.3",
    "B2.4",
    "B3.2",
    "B3.3",
    "B3.4",
    "B5.2",
    "B5.3",
    "B5.4",
    "B7.2",
    "B7.3",
    "B7.4",
    "B8.2",
    "B8.3",
    "B8.4",
    "B9.1",
    "B9.2",
    "B9.3",
    "C2",
    "C4",
)
EDIT_TASKS = ("B4.3", "B4.4")
CODE_TASKS = ("B4.2", "B6.1", "B6.2", "B6.3", "B6.4", "C1", "C3")


@pytest.fixture(scope="module")
def quality_tasks() -> dict[str, Task]:
    return {
        task.id: task for manifest in (COURSE, OWN) for task in load_dataset(manifest)
    }


def test_full_manifest_covers_course_and_own_baf() -> None:
    course = load_dataset(COURSE)
    own = load_dataset(OWN)
    assert [task.id for task in course] == [
        f"B{group}.{level}" for group in range(1, 9) for level in range(1, 4)
    ] + ["C1", "C2", "C3"]
    assert [task.id for task in own] == [f"B{group}.4" for group in range(1, 9)] + [
        "B9.1",
        "B9.2",
        "B9.3",
        "C4",
    ]
    expected_levels = {"1": "simple", "2": "medium", "3": "trap", "4": "own"}
    for task in course + own:
        spec = yaml.safe_load(
            (task.directory / "task.yaml").read_text(encoding="utf-8")
        )
        assert spec["check"]
        if task.baf == "composite":
            assert spec["level"] == "composite"
            assert len(spec["decomposition"]) >= 4
        else:
            assert spec["level"] == expected_levels[task.id[-1]]
        assert {file.path for file in task.fixture_files}.isdisjoint(
            {"check.py", "expected.yaml", "edits.yaml", "schema.json"}
        )


def test_course_search_fixture_has_200_modules(
    quality_tasks: dict[str, Task],
) -> None:
    task = quality_tasks["B2.2"]
    assert len(task.fixture_files) == 200
    readers = {
        file.path
        for file in task.fixture_files
        if b'getenv("DB_URL")' in file.content
        or b'environ["DB_URL"]' in file.content
        or b'environ.get("DB_URL")' in file.content
    }
    expected = yaml.safe_load(
        (task.directory / "expected.yaml").read_text(encoding="utf-8")
    )
    assert len(readers) == 12
    assert readers == set(expected["answer.txt"]["value"])


def _format_answer(kind: str, value: Any) -> str:
    if kind == "text":
        return str(value) + "\n"
    if kind == "unordered_lines":
        return "\n".join(reversed(value)) + "\n"
    if kind == "yaml":
        return yaml.safe_dump(value, allow_unicode=True)
    if kind == "json":
        return json.dumps(value, ensure_ascii=False)
    if kind == "ndjson":
        return "\n".join(json.dumps(row, ensure_ascii=False) for row in value) + "\n"
    if kind == "csv":
        stream = StringIO()
        csv.writer(stream).writerows(value)
        return stream.getvalue()
    if kind == "markdown_report":
        header, *rows = value["rows"]
        divider = ["---"] * len(header)
        table = ["| " + " | ".join(row) + " |" for row in (header, divider, *rows)]
        return "\n".join(["# Отчёт", "", *table, "", *value["lines"], ""])
    raise ValueError(kind)


@pytest.mark.parametrize("task_id", ARTIFACT_TASKS)
def test_artifact_check_accepts_reference_and_rejects_wrong_answer(
    task_id: str, quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks[task_id]
    workdir = prepare(task, tmp_path)
    assert check(task, workdir)["checker_status"] == "failed"

    expected = yaml.safe_load(
        (task.directory / "expected.yaml").read_text(encoding="utf-8")
    )
    for filename, spec in expected.items():
        content = _format_answer(spec["format"], spec["value"])
        (workdir / filename).write_text(content, encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "passed"

    for filename in expected:
        artifact = workdir / filename
        original = artifact.read_bytes()
        artifact.write_text("wrong answer\n", encoding="utf-8")
        assert check(task, workdir)["checker_status"] == "failed"
        artifact.write_bytes(original)


def test_yaml_codes_and_postal_values_must_stay_strings(
    quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks["B3.3"]
    workdir = prepare(task, tmp_path)
    countries = workdir / "countries.yaml"
    postal = workdir / "postal.yaml"
    countries.write_text("north: NO\ncentral: ON\nsouth: SE\n", encoding="utf-8")
    postal.write_text(
        "north: '0123'\ncentral: '0007'\nsouth: '2138'\n", encoding="utf-8"
    )
    assert check(task, workdir)["checker_status"] == "failed"
    countries.write_text("north: 'NO'\ncentral: 'ON'\nsouth: SE\n", encoding="utf-8")
    postal.write_text("north: 0123\ncentral: 0007\nsouth: 2138\n", encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "failed"


@pytest.mark.parametrize(
    ("task_id", "answer"),
    [
        ("B1.3", "2 процента"),
        ("B2.3", "src/plain.py"),
        ("B5.3", "yes"),
        ("B7.3", "no"),
        ("B8.3", "8\n5\n2026-01-10"),
        (
            "B9.3",
            'Модуль Архив: недоступен. Сообщение: "недоступен! E_42".\n'
            'Модуль Касса: доступен. Сообщение: "ПОЧИНИЛИ OK!".',
        ),
    ],
)
def test_trap_check_rejects_plausible_wrong_answer(
    task_id: str, answer: str, quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks[task_id]
    workdir = prepare(task, tmp_path)
    (workdir / task.answer_file).write_text(answer, encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "failed"


@pytest.mark.parametrize("task_id,answer", [("B7.1", "yes 35\n"), ("B8.1", "1025\n")])
def test_simple_reasoning_and_synthesis_answers(
    task_id: str, answer: str, quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks[task_id]
    workdir = prepare(task, tmp_path)
    target = workdir / "answer.txt"
    target.write_text(answer, encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "passed"
    target.write_text("no 20\n", encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "failed"


def _apply_reference_edits(task: Task, workdir: Path) -> None:
    edits = yaml.safe_load((task.directory / "edits.yaml").read_text(encoding="utf-8"))
    encoding = edits["encoding"]
    for filename, edit in edits["files"].items():
        target = workdir / filename
        target.write_bytes(
            target.read_bytes().replace(
                edit["old"].encode(encoding), edit["new"].encode(encoding)
            )
        )


@pytest.mark.parametrize("task_id", EDIT_TASKS)
def test_byte_edits_preserve_original_encoding_and_line_endings(
    task_id: str, quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks[task_id]
    workdir = prepare(task, tmp_path)
    assert check(task, workdir)["checker_status"] == "failed"
    _apply_reference_edits(task, workdir)
    assert check(task, workdir)["checker_status"] == "passed"

    target = workdir / task.answer_file
    encoding = "cp1251" if task_id == "B4.3" else "utf-8-sig"
    target.write_text(target.read_text(encoding=encoding), encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "failed"


@pytest.mark.parametrize("task_id", CODE_TASKS)
def test_missing_code_is_wrong_answer_without_docker(
    task_id: str, quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks[task_id]
    workdir = prepare(task, tmp_path)
    (workdir / task.answer_file).unlink(missing_ok=True)
    assert check(task, workdir)["checker_status"] == "failed"


REFERENCE_PYTHON = {
    "B6.1": """
import re


def slugify(text):
    return "-".join(token.lower() for token in re.findall(r"[A-Za-z0-9]+", text))
""",
    "B6.2": """
import re
from datetime import datetime


def parse_logs(text):
    result = {}
    pattern = r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"
    for line in text.splitlines():
        parts = line.split(maxsplit=2)
        if len(parts) != 3:
            continue
        timestamp, level, _ = parts
        if level not in {"INFO", "WARN", "ERROR"}:
            continue
        if not re.fullmatch(pattern, timestamp):
            continue
        try:
            datetime.strptime(timestamp, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            continue
        count = result.setdefault(timestamp[:13] + ":00Z", {"total": 0, "errors": 0})
        count["total"] += 1
        count["errors"] += level == "ERROR"
    return result
""",
    "B6.3": """
import re
from datetime import date


def parse(value):
    value = value.strip()
    if re.fullmatch(r"[0-9]{4}年[0-9]{2}月[0-9]{2}日", value):
        value = value.replace("年", "-").replace("月", "-").removesuffix("日")
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError(value)
    return date.fromisoformat(value)


def days_between(a, b):
    try:
        return (parse(b) - parse(a)).days
    except ValueError:
        return None
""",
    "B6.4": """
def merge_ranges(ranges):
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1] + 1:
            merged[-1][1] = max(end, merged[-1][1])
        else:
            merged.append([start, end])
    return merged
""",
    "C1": """
def active_totals(invoices):
    result = {}
    for invoice in invoices:
        if invoice["status"] != "cancelled":
            customer = invoice["customer"]
            result[customer] = result.get(customer, 0) + invoice["amount"]
    return result
""",
    "C3": """
def bucketize(values, width):
    result = {}
    for value in values:
        start = str(value // width * width)
        result[start] = result.get(start, 0) + 1
    return result
""",
}

BUCKET_TESTS = """
import unittest

from buckets import bucketize


class BucketTests(unittest.TestCase):
    def test_grouping(self):
        self.assertEqual(bucketize([3, 7, 10], 10), {"0": 2, "10": 1})

    def test_empty(self):
        self.assertEqual(bucketize([], 10), {})

    def test_negative(self):
        self.assertIn("-10", bucketize(values=[-1], width=10))
"""


@pytest.mark.docker
@pytest.mark.parametrize("task_id", CODE_TASKS)
def test_isolated_checker_accepts_reference_and_rejects_wrong_code(
    task_id: str, quality_tasks: dict[str, Task], tmp_path: Path
) -> None:
    task = quality_tasks[task_id]
    workdir = prepare(task, tmp_path)
    answer = workdir / task.answer_file
    if task_id == "B4.2":
        _apply_reference_edits(task, workdir)
    else:
        answer.write_text(REFERENCE_PYTHON[task_id], encoding="utf-8")
    if task_id == "C3":
        (workdir / "test_buckets.py").write_text(BUCKET_TESTS, encoding="utf-8")
        with (workdir / "README.md").open("a", encoding="utf-8") as readme:
            readme.write("\npython -B -m unittest test_buckets.py\n")
    assert check(task, workdir)["checker_status"] == "passed"
    answer.write_text("def wrong(*args):\n    return None\n", encoding="utf-8")
    assert check(task, workdir)["checker_status"] == "failed"


@pytest.mark.docker
@pytest.mark.parametrize("scope", ["module", "setUp"])
@pytest.mark.parametrize(
    ("test_case", "call", "assertion"),
    [
        ("empty", "bucketize([], 10)", "self.assertEqual(bucketize([], 10), {})"),
        (
            "negative",
            "bucketize(values=[-1], width=10)",
            'self.assertIn("-10", bucketize(values=[-1], width=10))',
        ),
    ],
)
def test_c3_rejects_agent_tests_omitting_required_case(
    quality_tasks: dict[str, Task],
    tmp_path: Path,
    test_case: str,
    call: str,
    assertion: str,
    scope: str,
) -> None:
    task = quality_tasks["C3"]
    workdir = prepare(task, tmp_path)
    (workdir / task.answer_file).write_text(REFERENCE_PYTHON["C3"], encoding="utf-8")
    if scope == "module":
        tests = BUCKET_TESTS.replace(
            "class BucketTests", f"{call}\n\n\nclass BucketTests"
        )
    else:
        tests = BUCKET_TESTS.replace(
            "    def test_grouping(self):",
            f"    def setUp(self):\n        {call}\n\n    def test_grouping(self):",
        )
    tests = tests.replace(
        f"    def test_{test_case}(self):\n        {assertion}\n",
        "    def test_exact_boundary(self):\n"
        '        self.assertEqual(bucketize([20, 20], 10), {"20": 2})\n',
    )
    (workdir / "test_buckets.py").write_text(tests, encoding="utf-8")
    with (workdir / "README.md").open("a", encoding="utf-8") as readme:
        readme.write("\npython -B -m unittest test_buckets.py\n")
    assert check(task, workdir)["checker_status"] == "failed"


@pytest.mark.docker
@pytest.mark.parametrize(
    ("decorator", "outcome"),
    [
        pytest.param("", 'self.skipTest("example")', id="skip"),
        pytest.param("    @unittest.expectedFailure\n", "self.fail()", id="xfail"),
    ],
)
def test_c3_rejects_edge_inputs_in_unsuccessful_tests(
    quality_tasks: dict[str, Task], tmp_path: Path, decorator: str, outcome: str
) -> None:
    task = quality_tasks["C3"]
    workdir = prepare(task, tmp_path)
    (workdir / task.answer_file).write_text(REFERENCE_PYTHON["C3"], encoding="utf-8")
    tests = BUCKET_TESTS.replace(
        "    def test_negative(self):\n"
        '        self.assertIn("-10", bucketize(values=[-1], width=10))\n',
        "    def test_exact_boundary(self):\n"
        '        self.assertEqual(bucketize([20, 20], 10), {"20": 2})\n\n'
        f"{decorator}    def test_negative(self):\n"
        "        bucketize([-1], 10)\n"
        f"        {outcome}\n",
    )
    (workdir / "test_buckets.py").write_text(tests, encoding="utf-8")
    with (workdir / "README.md").open("a", encoding="utf-8") as readme:
        readme.write("\npython -B -m unittest test_buckets.py\n")
    assert check(task, workdir)["checker_status"] == "failed"


@pytest.mark.docker
@pytest.mark.parametrize("scope", ["setUp", "setUpClass"])
def test_c3_accepts_agent_tests_with_indexed_assertions(
    quality_tasks: dict[str, Task], tmp_path: Path, scope: str
) -> None:
    task = quality_tasks["C3"]
    workdir = prepare(task, tmp_path)
    (workdir / task.answer_file).write_text(REFERENCE_PYTHON["C3"], encoding="utf-8")
    receiver = "cls" if scope == "setUpClass" else "self"
    decorator = "    @classmethod\n" if scope == "setUpClass" else ""
    tests = (
        BUCKET_TESTS.replace(
            "    def test_grouping(self):",
            f"{decorator}    def {scope}({receiver}):\n"
            f"        {receiver}.empty = bucketize([], 10)\n"
            f'        {receiver}.negative_count = bucketize([-1], 10)["-10"]\n\n'
            "    def test_grouping(self):",
        )
        .replace(
            'self.assertEqual(bucketize([3, 7, 10], 10), {"0": 2, "10": 1})',
            'self.assertEqual(bucketize([3, 7, 10], 10)["0"], 2)',
        )
        .replace(
            "self.assertEqual(bucketize([], 10), {})",
            "self.assertEqual(self.empty, {})",
        )
        .replace(
            '        self.assertIn("-10", bucketize(values=[-1], width=10))',
            "        self.assertEqual(self.negative_count, 1)",
        )
    )
    (workdir / "test_buckets.py").write_text(tests, encoding="utf-8")
    with (workdir / "README.md").open("a", encoding="utf-8") as readme:
        readme.write("\npython -B -m unittest test_buckets.py\n")
    assert check(task, workdir)["checker_status"] == "passed"


@pytest.mark.docker
@pytest.mark.parametrize("assert_constant", [False, True])
def test_c3_rejects_vacuous_agent_tests(
    quality_tasks: dict[str, Task], tmp_path: Path, assert_constant: bool
) -> None:
    task = quality_tasks["C3"]
    workdir = prepare(task, tmp_path)
    (workdir / task.answer_file).write_text(
        "DEFAULT_WIDTH = 10\n" + REFERENCE_PYTHON["C3"], encoding="utf-8"
    )
    constant_check = "        self.assertEqual(buckets.DEFAULT_WIDTH, 10)\n"
    (workdir / "test_buckets.py").write_text(
        "import unittest\n"
        "import buckets\n"
        "from buckets import bucketize\n\n"
        "class VacuousTests(unittest.TestCase):\n"
        "    def test_empty(self):\n        bucketize([], 10)\n"
        "    def test_negative(self):\n        bucketize([-1], 10)\n"
        "    def test_grouping(self):\n        bucketize([1], 10)\n"
        + (constant_check if assert_constant else ""),
        encoding="utf-8",
    )
    with (workdir / "README.md").open("a", encoding="utf-8") as readme:
        readme.write("\npython -B -m unittest test_buckets.py\n")
    assert check(task, workdir)["checker_status"] == "failed"

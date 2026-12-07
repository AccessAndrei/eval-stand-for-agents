"""Загрузка полного доверенного набора до первого обращения к gateway."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from contracts import ContractError
from contracts.mounted import VERSION, validate_mounted
from contracts.tool_evidence import CommandEvidenceRule, load_command_evidence_rules
from contracts.validation import validate_task_id

from .mounted_files import (
    MAX_WORKTREE_FILES,
    WorkspaceTreeError,
    export_path,
    read_fixture_tree,
)

MAX_FIXTURE_BYTES = 1_000_000
MAX_FIXTURE_FILES = MAX_WORKTREE_FILES
COMMAND_EVIDENCE_FILE = "command-evidence.json"
PROTECTED_PATH = "input"


@dataclass(frozen=True)
class FixtureFile:
    path: str
    content: bytes
    sha256: str
    read_only: bool = False


@dataclass(frozen=True)
class Task:
    id: str
    baf: str
    directory: Path
    messages: tuple[str, ...]
    timeout_s: int
    fixture_files: tuple[FixtureFile, ...]
    command_evidence_rule: CommandEvidenceRule | None = None
    fixture_directories: tuple[str, ...] = ()
    answer_file: str = ""

    @property
    def checker_path(self) -> Path:
        return self.directory / "check.py"

    @property
    def evidence_required(self) -> bool:
        return self.command_evidence_rule is not None

    @property
    def input_manifest(self) -> dict[str, str]:
        return {file.path: file.sha256 for file in self.fixture_files if file.read_only}

    def mounted_request(self, run_id: str) -> dict[str, Any]:
        return {
            "run_id": run_id,
            "task_id": self.id,
            "prompt": "\n".join(self.messages),
            "timeout_s": self.timeout_s,
        }


class CatalogError(ValueError):
    """Неполное или недопустимое доверенное описание задачи."""


class _UniqueLoader(yaml.SafeLoader):
    pass


def _unique_mapping(loader: _UniqueLoader, node: yaml.MappingNode) -> dict:
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node)
        if not isinstance(key, str) or key in result:
            raise CatalogError("Ключ YAML повторён либо не является строкой")
        result[key] = loader.construct_object(value_node)
    return result


_UniqueLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _unique_mapping
)


def _load_yaml(path: Path) -> dict:
    try:
        if not path.is_file():
            raise CatalogError(f"Описание {path.name} должно быть обычным файлом")
        if path.stat().st_size > 65_536:
            raise CatalogError("Описание превышает 64 КиБ")
        value = yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueLoader)
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise CatalogError(f"Не удалось прочитать описание {path.name}") from exc
    if not isinstance(value, dict):
        raise CatalogError("Описание должно быть объектом YAML")
    return value


def _relative_path(value: object) -> str:
    if not isinstance(value, str) or not value or "\\" in value or "\0" in value:
        raise CatalogError("Недопустимый относительный путь")
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in ("", ".", "..") for part in value.split("/")):
        raise CatalogError("Недопустимый относительный путь")
    return value


def _contained_path(root: Path, value: object) -> Path:
    relative = _relative_path(value)
    candidate = root
    for part in PurePosixPath(relative).parts:
        candidate /= part
        if candidate.is_symlink():
            raise CatalogError("Символические ссылки в исходных файлах запрещены")
    return candidate


def _paths(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise CatalogError("Ожидался список файлов")
    paths = tuple(_relative_path(item) for item in value)
    if len(paths) != len(set(paths)):
        raise CatalogError("Список файлов содержит повторения")
    return paths


def _fixture(
    directory: Path, data: dict
) -> tuple[tuple[FixtureFile, ...], tuple[str, ...]]:
    declared = _paths(data.get("fixture_files"))
    protected = _paths(data.get("read_only_files", []))
    if not set(protected).issubset(declared):
        raise CatalogError("Защищённые файлы отсутствуют в fixture_files")
    root = directory / "fixture"
    if root.is_symlink() or not root.is_dir():
        raise CatalogError("Каталог fixture отсутствует либо является ссылкой")
    try:
        tree, contents = read_fixture_tree(
            root, max_bytes=MAX_FIXTURE_BYTES, max_files=MAX_FIXTURE_FILES
        )
    except WorkspaceTreeError as error:
        raise CatalogError(f"Некорректная fixture ({error})") from error
    if not declared or set(declared) != contents.keys():
        raise CatalogError("Fixture неполна либо содержит необъявленные файлы")
    return (
        tuple(
            FixtureFile(name, content, sha256(content).hexdigest(), name in protected)
            for name, content in sorted(contents.items())
        ),
        tree.directories,
    )


def load_catalog_command_rules(root: Path) -> dict[str, CommandEvidenceRule]:
    try:
        return load_command_evidence_rules(_contained_path(root, COMMAND_EVIDENCE_FILE))
    except (ContractError, OSError, ValueError) as error:
        raise CatalogError(
            "Не удалось прочитать правила доказательства команд"
        ) from error


def _validate_evidence(
    data: dict, files: tuple[FixtureFile, ...], rule: CommandEvidenceRule | None
) -> None:
    evidence = data.get("evidence")
    protected_root = tuple(
        file for file in files if file.path.startswith(PROTECTED_PATH + "/")
    )
    protected = tuple(file for file in files if file.read_only)
    if rule is None:
        if evidence is not None or protected:
            raise CatalogError("Неожиданный контракт доказательства")
    elif evidence != "commandExecution" or not protected or protected != protected_root:
        raise CatalogError("Доказательство команды требует защищённых файлов в input/")


def _load_task(
    root: Path,
    task_id: str,
    relative_directory: object,
    rule: CommandEvidenceRule | None,
) -> Task:
    directory = _contained_path(root, relative_directory)
    data = _load_yaml(_contained_path(directory, "task.yaml"))
    baf = data.get("baf")
    messages = data.get("messages")
    timeout = data.get("timeout_s")
    if data.get("id") != task_id:
        raise CatalogError("Идентификатор задачи не совпадает с манифестом")
    if not isinstance(baf, str) or not baf.strip():
        raise CatalogError("Категория БАФ должна быть непустой строкой")
    if (
        not isinstance(messages, list)
        or not messages
        or any(
            not isinstance(message, str) or not message.strip() for message in messages
        )
    ):
        raise CatalogError("В задаче нет текста задания")
    if type(timeout) is not int or not 1 <= timeout <= 3600:
        raise CatalogError("Недопустимый timeout_s")
    if not _contained_path(directory, "check.py").is_file():
        raise CatalogError("У задачи отсутствует доверенный check.py")
    answer_file = _relative_path(data.get("answer_file"))
    fixture_files, fixture_directories = _fixture(directory, data)
    _validate_evidence(data, fixture_files, rule)
    if rule is not None:
        messages = [
            message.replace("{cwd}", rule.cwd).replace("{command}", rule.command)
            for message in messages
        ]
    return Task(
        id=task_id,
        baf=baf,
        directory=directory,
        messages=tuple(messages),
        timeout_s=timeout,
        fixture_files=fixture_files,
        command_evidence_rule=rule,
        fixture_directories=fixture_directories,
        answer_file=answer_file,
    )


def validate_mounted_task(task: Task, *, check_answer_path: bool) -> None:
    if check_answer_path:
        try:
            export_path(task.answer_file)
        except WorkspaceTreeError as error:
            raise CatalogError(
                f"Задача {task.id} задаёт недоступный путь ответа"
            ) from error
    try:
        validate_mounted(
            "run_start", {"version": VERSION, **task.mounted_request("0" * 32)}
        )
    except ContractError as error:
        raise CatalogError(
            f"Задача {task.id} не соответствует схеме запуска v1"
        ) from error


def load_dataset(path: Path) -> tuple[Task, ...]:
    """Проверить весь манифест и загрузить исходные файлы до запуска."""
    path = path.resolve()
    data = _load_yaml(path)
    entries = data.get("tasks")
    if type(data.get("version")) is not int or data["version"] != 0:
        raise CatalogError("Неподдерживаемая версия манифеста")
    if not isinstance(entries, list) or not entries:
        raise CatalogError("Датасет должен содержать непустой список задач")
    directories: dict[str, object] = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"id", "directory"}:
            raise CatalogError("Запись датасета должна содержать id и directory")
        task_id = entry["id"]
        try:
            validate_task_id(task_id)
        except ContractError as error:
            raise CatalogError("Недопустимый идентификатор задачи") from error
        if task_id in directories:
            raise CatalogError("Идентификаторы задач в датасете повторяются")
        directories[task_id] = entry["directory"]
    rules_path = _contained_path(path.parent, COMMAND_EVIDENCE_FILE)
    rules = load_catalog_command_rules(path.parent) if rules_path.exists() else {}
    tasks = tuple(
        _load_task(path.parent, task_id, directory, rules.get(task_id))
        for task_id, directory in directories.items()
    )
    for task in tasks:
        validate_mounted_task(task, check_answer_path=True)
    return tasks

"""Правило привязки доверенного события к ожидаемой команде."""

import json
import re
import shlex
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from .validation import validate_task_id

AGENT_COMMAND_SOURCES = ("agent", "unifiedExecStartup")
MAX_COMMAND_BYTES = 16_384
MAX_RULES_BYTES = 262_144


@dataclass(frozen=True)
class CommandEvidenceRule:
    command_kind: str
    command: str
    cwd: str


def is_command_kind(value: object) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value) is not None
    )


def parse_command_evidence_rule(value: object) -> CommandEvidenceRule:
    if not isinstance(value, dict) or value.keys() != {
        "command_kind",
        "command",
        "cwd",
    }:
        raise ValueError("invalid_command_evidence_rule")
    kind, command, cwd = value["command_kind"], value["command"], value["cwd"]
    if (
        not is_command_kind(kind)
        or not isinstance(command, str)
        or not command
        or command != command.strip()
        or "\0" in command
        or len(command.encode("utf-8")) > MAX_COMMAND_BYTES
        or not isinstance(cwd, str)
        or len(cwd.encode("utf-8")) > 4096
        or any(ord(char) < 32 or ord(char) == 127 for char in cwd)
    ):
        raise ValueError("invalid_command_evidence_rule")
    directory = PurePosixPath(cwd)
    if (
        directory.parts[:2] != ("/", "work")
        or ".." in directory.parts
        or directory.as_posix() != cwd
    ):
        raise ValueError("invalid_command_evidence_rule")
    return CommandEvidenceRule(kind, command, cwd)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_command_evidence_field")
        result[key] = value
    return result


def load_command_evidence_rules(path: Path) -> dict[str, CommandEvidenceRule]:
    with path.open("rb") as stream:
        payload = stream.read(MAX_RULES_BYTES + 1)
    if len(payload) > MAX_RULES_BYTES:
        raise ValueError("command_evidence_rules_too_large")
    try:
        document = json.loads(payload, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        raise ValueError("invalid_command_evidence_rules") from None
    if not isinstance(document, dict):
        raise ValueError("invalid_command_evidence_rules")
    rules = {}
    for task_id, raw_rule in document.items():
        validate_task_id(task_id)
        rules[task_id] = parse_command_evidence_rule(raw_rule)
    return rules


def matches_command(command: object, expected: str) -> bool:
    if not isinstance(command, str) or len(command) > MAX_COMMAND_BYTES:
        return False
    if command == expected:
        return True
    try:
        # Codex кодирует argv через shlex_join. Тело оболочки проверяется точно.
        return shlex.split(command, posix=True) == ["/usr/bin/bash", "-lc", expected]
    except ValueError:
        return False

"""Подготовка Cargo.lock и запись происхождения бинарника в Dockerfile.codex."""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import re
import subprocess
import tomllib
from pathlib import Path
from typing import Any

COMMIT = "01fc69f4026735edfdf6789820549727a4867b11"
VERSION = "0.159.3"
IMAGE = f"eval-stand-codex:{VERSION}"


def command(args: list[str]) -> str:
    return subprocess.check_output(args, text=True, timeout=30).strip()


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def lock_packages(document: dict[str, Any]) -> list[tuple[Any, ...]]:
    """Идентичность всех внешних зависимостей, без локальных workspace-версий."""
    return sorted(
        (item["name"], item["version"], item["source"], item.get("checksum"))
        for item in document["package"]
        if "source" in item
    )


def normalize_lock(root: Path) -> dict[str, Any]:
    workspace = tomllib.loads((root / "Cargo.toml").read_text())
    version = workspace["workspace"]["package"]["version"]
    names = set()
    for path in root.rglob("Cargo.toml"):
        package = tomllib.loads(path.read_text()).get("package", {})
        if package.get("version") == {"workspace": True}:
            names.add(package["name"])
    path = root / "Cargo.lock"
    original = path.read_text()
    before = tomllib.loads(original)
    changes: dict[str, tuple[str, str]] = {}
    sections = original.split("[[package]]")
    for index in range(1, len(sections)):
        package = tomllib.loads("[[package]]" + sections[index])["package"][0]
        if (
            "source" not in package
            and package["name"] in names
            and package["version"] != version
        ):
            changes[package["name"]] = (package["version"], version)
            sections[index] = re.sub(
                r'^version = "[^"]+"',
                f'version = "{version}"',
                sections[index],
                count=1,
                flags=re.MULTILINE,
            )
    normalized = "[[package]]".join(sections)
    for name, (old, new) in changes.items():
        normalized = normalized.replace(f'"{name} {old}"', f'"{name} {new}"')
    after = tomllib.loads(normalized)
    if lock_packages(before) != lock_packages(after):
        raise ValueError("Нормализация изменила внешние зависимости")
    evidence = root / ".build-evidence"
    evidence.mkdir(exist_ok=True)
    (evidence / "lock-normalization.patch").write_text(
        "".join(
            difflib.unified_diff(
                original.splitlines(keepends=True),
                normalized.splitlines(keepends=True),
                fromfile="upstream/Cargo.lock",
                tofile="normalized/Cargo.lock",
            )
        )
    )
    report = {
        "before_sha256": hashlib.sha256(original.encode()).hexdigest(),
        "after_sha256": hashlib.sha256(normalized.encode()).hexdigest(),
        "workspace_version_changes": changes,
        "external_dependencies_unchanged": True,
    }
    write_json(evidence / "lock-normalization.json", report)
    path.write_text(normalized)
    return report


def provenance(root: Path) -> None:
    evidence = root / ".build-evidence"
    value = {
        "source_commit": command(["git", "-C", str(root), "rev-parse", "HEAD"]),
        "origin": "source_build",
        "version": VERSION,
        "rustc": command(["rustc", "--version"]),
        "cargo": command(["cargo", "--version"]),
        "architecture": command(["uname", "-m"]),
        "profile": "dev-small",
        "jobs": 1,
        "incremental": False,
        "binary_sha256": hashlib.sha256(Path("/out/codex").read_bytes()).hexdigest(),
        "binary_version": command(["/out/codex", "--version"]),
        "lock": json.loads((evidence / "lock-normalization.json").read_text()),
    }
    if value["source_commit"] != COMMIT:
        raise ValueError("Исходный commit изменился")
    validate_version(value["binary_version"])
    write_json(evidence / "provenance.json", value)


def validate_version(actual: str) -> None:
    if actual.strip() != f"codex-cli {VERSION}":
        raise ValueError("Версия собранного бинарника не соответствует закреплённой")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--normalize-lock", type=Path)
    action.add_argument("--write-provenance", type=Path)
    args = parser.parse_args()
    if args.normalize_lock:
        normalize_lock(args.normalize_lock)
    else:
        provenance(args.write_provenance)


if __name__ == "__main__":
    main()

"""Сверка только помеченных ресурсов проекта после потери локального журнала."""

from __future__ import annotations

from typing import TYPE_CHECKING

from contracts import ContractError
from contracts.validation import validate_fingerprint, validate_storage_id

from .config import OWNER, PREFIX
from .manager import (
    RESOURCE_TYPES,
    WORKSPACE_REF,
    ManagerError,
    docker_name,
    resource_name,
)

if TYPE_CHECKING:
    from .manager import Manager


async def discover_orphans(
    manager: Manager,
) -> tuple[list[dict], dict[str, ManagerError]]:
    unsaved = []
    conflicts = {}
    filters = [
        "--filter",
        f"label={PREFIX}.owner={OWNER}",
        "--filter",
        f"label={PREFIX}.project={manager.project}",
    ]
    commands = {
        "container": ["container", "ls", "-a", *filters, "--format", "{{.Names}}"],
        "volume": ["volume", "ls", *filters, "--format", "{{.Name}}"],
    }
    for kind, command in commands.items():
        reply = await manager.docker.command(command, limit=65536)
        for name in reply.stdout.decode().splitlines():
            info = await manager.docker.inspect(kind, name)
            if info is None:
                continue
            config = info if kind == "volume" else info.get("Config") or {}
            labels = config.get("Labels") or {}
            try:
                record = _record(manager, kind, name, labels)
            except (ContractError, KeyError):
                # Неизвестная разметка не даёт права на удаление.
                continue
            session_id = record["run_id"]
            path = manager._path(session_id)
            try:
                current = manager._read_cleanup_record(path)
            except FileNotFoundError:
                try:
                    manager._save(record)
                except OSError:
                    unsaved.append(record)
            except ManagerError as error:
                conflicts[session_id] = error
            else:
                if (
                    current.get("handle") != record["handle"]
                    or current.get("workspace") != record["workspace"]
                ):
                    conflicts[session_id] = ManagerError("orphan_handle_conflict")
                elif (
                    current.get("fingerprint") != record["fingerprint"]
                    or current["cleanup_status"] == "success"
                ):
                    conflicts[session_id] = ManagerError(
                        "workspace_cleanup_unconfirmed", 503
                    )
    return unsaved, conflicts


def _record(manager: Manager, kind: str, name: str, labels: dict) -> dict:
    role = labels[f"{PREFIX}.role"]
    if RESOURCE_TYPES.get(role) != kind:
        raise KeyError("resource_role")
    record = {
        "run_id": labels[f"{PREFIX}.run"],
        "project_id": labels[f"{PREFIX}.project"],
        "handle": labels[f"{PREFIX}.handle"],
        "fingerprint": labels[f"{PREFIX}.fingerprint"],
        "state": "recovering",
        "collection_status": "not_started",
        "cleanup_status": "not_started",
        "errors": [],
    }
    for key in ("run_id", "project_id", "handle"):
        validate_storage_id(record[key])
    validate_fingerprint(record["fingerprint"])
    record["name"] = resource_name(record["project_id"], record["run_id"])
    workspace_ref = labels.get(f"{PREFIX}.workspace_ref")
    mode = labels.get(f"{PREFIX}.workspace_mode")
    if (
        mode not in ("ro", "rw")
        or not isinstance(workspace_ref, str)
        or not WORKSPACE_REF.fullmatch(workspace_ref)
    ):
        raise KeyError("workspace_identity")
    record["workspace"] = {"workspace_ref": workspace_ref, "mode": mode}
    if name != docker_name(record["name"], role) or any(
        labels.get(key) != value for key, value in manager._labels(record, role).items()
    ):
        raise KeyError("resource_identity")
    return {
        **record,
        "execution_started": True,
        "request": None,
    }

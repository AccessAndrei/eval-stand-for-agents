"""Жизненный цикл среды: запись перед побочным эффектом и отсутствие replay."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import secrets
import stat
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from weakref import WeakValueDictionary

from contracts import ContractError
from contracts.mounted import VERSION, validate_mounted
from contracts.validation import validate_fingerprint, validate_storage_id
from services.common import MOUNTED_SESSION_SLOTS, mounted_session_slots
from services.common.processes import stop_group
from services.common.storage import StorageBudgetExceeded, atomic_json

from .capacity import (
    DOCKER_MIN_FREE_BYTES,
    SESSION_RESERVE_BYTES,
    TURN_RESERVE_BYTES,
    MountedCapacity,
)
from .config import AGENT_UID, CODEX, OWNER, PREFIX, PYTHON, SUPERVISOR_UID, Limits
from .docker import Docker, DockerError, DockerStorageError
from .workspace_driver import ENGINE_RPC_TIMEOUT_S, WorkspaceDriver

RESOURCE_TYPES = {
    "collector": "container",
    "sandbox": "container",
    "workspace": "volume",
}
WORKSPACE_REF = re.compile(r"[a-f0-9]{32}")
MOUNTED_EXEC_WRAPPER = (
    "import os,sys;os.write(1,bytes.fromhex(sys.argv[1]));"
    "os.execv(sys.argv[2],[sys.argv[2],'exec-server','--listen','stdio'])"
)


@dataclass(frozen=True)
class MountedExecutor:
    session_id: str
    run_id: str
    process: asyncio.subprocess.Process
    timeout_s: int
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    stop_requested: asyncio.Event = field(default_factory=asyncio.Event)
    drained: asyncio.Event = field(default_factory=asyncio.Event)
    failure: dict[str, str] = field(default_factory=dict)


class ManagerError(RuntimeError):
    def __init__(self, code: str, http_status: int = 409) -> None:
        super().__init__(code)
        self.code = code
        self.http_status = http_status


def resource_name(project: str, run: str) -> str:
    digest = hashlib.sha256(f"{project}\0{run}".encode()).hexdigest()[:32]
    return f"eval-{digest}"


def docker_name(sandbox: str, role: str) -> str:
    return sandbox if role == "sandbox" else f"{sandbox}-{role}"


class Manager:
    def __init__(
        self,
        root: Path,
        project: str,
        image: str,
        docker: Docker | None = None,
        limits: Limits | None = None,
        *,
        ipc_volume: str,
        minimum_free: int = DOCKER_MIN_FREE_BYTES,
        session_slots: int | str = MOUNTED_SESSION_SLOTS,
    ) -> None:
        validate_storage_id(project)
        if not image or image.startswith("-"):
            raise ValueError("invalid_image")
        self.session_slots = mounted_session_slots(session_slots)
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.root, self.project, self.image = root, project, image
        self.docker, self.limits = docker or Docker(), limits or Limits()
        self.capacity = MountedCapacity(root, minimum_free)
        self.workspace_driver = WorkspaceDriver(
            self.docker,
            root / "workspace-driver" / "identity.json",
            project,
            ipc_volume,
        )
        self.lifecycle = asyncio.Lock()
        self.session_locks: WeakValueDictionary[str, asyncio.Lock] = (
            WeakValueDictionary()
        )
        self.mounted_executors: dict[tuple[str, str], MountedExecutor] = {}
        self.helper = Path(__file__).with_name("helpers.py").read_text()
        self.closing = False
        self.persistence_failed = False
        self.unclean_workspaces: set[str] = set()

    @asynccontextmanager
    async def _session(self, session_id: str) -> AsyncIterator[None]:
        async with self.lifecycle:
            lock = self.session_locks.get(session_id)
            if lock is None:
                lock = self.session_locks[session_id] = asyncio.Lock()
        async with lock:
            yield

    @asynccontextmanager
    async def _exclusive_lifecycle(self) -> AsyncIterator[None]:
        # Закрываем вход новых операций и дожидаемся уже принятых.
        async with self.lifecycle, AsyncExitStack() as stack:
            for lock in tuple(self.session_locks.values()):
                await stack.enter_async_context(lock)
            yield

    def _path(self, run_id: str) -> Path:
        validate_storage_id(run_id)
        return self.root / f"{run_id}.json"

    def _load(self, run_id: str) -> dict:
        path = self._path(run_id)
        if not path.exists():
            raise ManagerError("unknown_run", 404)
        return json.loads(path.read_text())

    def _read_cleanup_record(self, path: Path) -> dict:
        try:
            info = path.lstat()
        except FileNotFoundError:
            raise
        except OSError as error:
            raise ManagerError("cleanup_failed", 503) from error
        try:
            if not stat.S_ISREG(info.st_mode):
                raise ManagerError("cleanup_failed", 503)
            record = json.loads(path.read_text())
            validate_storage_id(path.stem)
        except (OSError, UnicodeError, json.JSONDecodeError, ContractError) as error:
            raise ManagerError("cleanup_failed", 503) from error
        if (
            not isinstance(record, dict)
            or record.get("run_id") != path.stem
            or record.get("cleanup_status") not in ("not_started", "success", "failed")
        ):
            raise ManagerError("cleanup_failed", 503)
        if record["cleanup_status"] == "success" and record.get("workspace") is None:
            return record
        if (
            record.get("project_id") != self.project
            or record.get("name") != resource_name(self.project, path.stem)
            or not isinstance(record.get("errors"), list)
        ):
            raise ManagerError("cleanup_failed", 503)
        try:
            validate_storage_id(record.get("handle"))
            validate_fingerprint(record.get("fingerprint"))
            if (turn := record.get("mounted_turn")) is not None:
                if not isinstance(turn, dict):
                    raise ContractError("Неизвестный формат записи запуска")
                validate_storage_id(turn.get("run_id"))
        except ContractError as error:
            raise ManagerError("cleanup_failed", 503) from error
        self._validate_cleanup_workspace(record)
        return record

    def _save(self, record: dict, *, finalizing: bool = False) -> None:
        try:
            session_id = record["run_id"]
            path = self._path(session_id)
            turn = record.get("mounted_turn") or {}
            if not finalizing and turn.get("reserved_storage"):
                name = self.capacity.turn(session_id, turn["run_id"])
                self.capacity.save(name, path, record)
            elif record.get("reserved_storage"):
                self.capacity.save(self.capacity.session(session_id), path, record)
            else:
                atomic_json(path, record)
        except OSError:
            self.persistence_failed = True
            raise

    def _labels(self, record: dict, role: str) -> dict[str, str]:
        labels = {
            f"{PREFIX}.{key}": value
            for key, value in {
                "owner": OWNER,
                "project": self.project,
                "run": record["run_id"],
                "handle": record["handle"],
                "fingerprint": record["fingerprint"],
                "role": role,
            }.items()
        }
        if workspace := record.get("workspace"):
            labels[f"{PREFIX}.workspace_ref"] = workspace["workspace_ref"]
            labels[f"{PREFIX}.workspace_mode"] = workspace["mode"]
        return labels

    def _label_args(self, record: dict, role: str) -> list[str]:
        labels = [
            part
            for pair in self._labels(record, role).items()
            for part in ("--label", "=".join(pair))
        ]
        # Compose добавляет метки в build image; динамическая среда не является
        # его сервисом и должна удаляться только после collect через менеджер.
        return labels + [
            "--label",
            "com.docker.compose.project=",
            "--label",
            "com.docker.compose.service=",
            "--label",
            "com.docker.compose.version=",
        ]

    async def _owned(self, record: dict, role: str) -> dict | None:
        kind = RESOURCE_TYPES[role]
        info = await self.docker.inspect(kind, docker_name(record["name"], role))
        if info is not None:
            labels = (
                info.get("Labels")
                if kind == "volume"
                else info.get("Config", {}).get("Labels")
            )
            if not labels or any(
                labels.get(k) != v for k, v in self._labels(record, role).items()
            ):
                raise ManagerError("foreign_resource", 403)
            if kind == "volume" and (
                info.get("Driver") != self.workspace_driver.name
                or info.get("Options") != record["workspace"]
            ):
                raise ManagerError("foreign_resource", 403)
        return info

    def _check_project(self, project: str) -> None:
        if project != self.project:
            raise ManagerError("foreign_project", 403)

    async def mounted_transport_failure(
        self,
        link: MountedExecutor,
        *,
        timed_out: bool = False,
        returncode: int | None = None,
    ) -> None:
        async with self._session(link.session_id):
            pair = (link.session_id, link.run_id)
            if (
                self.mounted_executors.get(pair) is not link
                or link.stop_requested.is_set()
                or link.drained.is_set()
                or link.failure
            ):
                return
            record = self._load(link.session_id)
            turn = record.get("mounted_turn") or {}
            if turn.get("run_id") != link.run_id or record["state"] != "executing":
                return
            message = "Прерван обмен с exec-server"
            if timed_out:
                message = "Истёк срок канала exec-server"
            elif returncode is not None:
                message = (
                    f"exec-server завершился с кодом {returncode} во время исполнения"
                )
            link.failure.update(
                stage="execution",
                code="timeout" if timed_out else "transport_error",
                message=message,
            )
            turn.setdefault("errors", []).append(link.failure)
            try:
                self._save(record)
            except OSError:
                pass  # Сбор по той же привязке сохраняет наблюдение из памяти.

    def _by_handle(self, handle: str, run_id: str, project: str) -> dict:
        self._check_project(project)
        record = self._load(run_id)
        if not secrets.compare_digest(record["handle"], handle):
            raise ManagerError("foreign_handle", 403)
        return record

    def _mounted_provision_request(
        self, request: dict[str, Any]
    ) -> tuple[dict[str, Any], dict[str, str]]:
        self._validate_workspace("manager_provision", request)
        self._validate_session_identity(request)
        workspace = {key: request[key] for key in ("mode", "workspace_ref")}
        fingerprint = hashlib.sha256(
            json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        return (
            {**request, "run_id": request["session_id"], "fingerprint": fingerprint},
            workspace,
        )

    async def provision_mounted(self, request: dict[str, Any]) -> dict:
        normalized, workspace = self._mounted_provision_request(request)
        record = await self._provision(normalized, workspace=workspace)
        return self._mounted_status(record)

    def _admit_locked(
        self, request: dict[str, Any], workspace: dict[str, str], *, hold_slot: bool
    ) -> dict:
        session_id = request["run_id"]
        if self._path(session_id).exists():
            record = self._load(session_id)
            if record["request"] != request or record.get("workspace") != workspace:
                raise ManagerError("run_conflict")
            return record
        if self.closing:
            raise ManagerError("manager_stopping", 503)
        if self.persistence_failed:
            raise ManagerError("storage_budget_exceeded", 507)
        active = 0
        for path in self.root.glob("*.json"):
            previous = json.loads(path.read_text())
            cleanup = previous["cleanup_status"]
            if cleanup == "failed" or (
                not previous.get("workspace") and cleanup != "success"
            ):
                raise ManagerError("busy")
            if previous.get("admission_held") or cleanup != "success":
                active += 1
        if active >= self.session_slots:
            raise ManagerError("busy")
        name = self.capacity.session(session_id)
        try:
            self.capacity.reserve(name, SESSION_RESERVE_BYTES)
        except StorageBudgetExceeded as error:
            raise ManagerError("storage_budget_exceeded", 507) from error
        record = self._new_record(request)
        record.update(
            workspace=workspace,
            state="reserved",
            reserved_storage=True,
            admission_held=hold_slot,
        )
        try:
            self._save(record)
        except OSError as error:
            if not self._path(session_id).exists():
                self.capacity.release(name)
                raise
            raise ManagerError("admission_state_unconfirmed", 503) from error
        return record

    async def admit_mounted(self, request: dict[str, Any]) -> dict[str, str]:
        normalized, workspace = self._mounted_provision_request(request)
        self._check_project(normalized["project_id"])
        async with self._session(normalized["session_id"]):
            if self.closing:
                raise ManagerError("manager_stopping", 503)
            record = self._admit_locked(normalized, workspace, hold_slot=True)
            if record["state"] == "released":
                raise ManagerError("workspace_already_closed")
            return {"version": VERSION, "status": "reserved"}

    async def return_mounted_admission(self, request: dict[str, Any]) -> dict[str, str]:
        normalized, workspace = self._mounted_provision_request(request)
        self._check_project(normalized["project_id"])
        async with self._session(normalized["session_id"]):
            try:
                record = self._load(normalized["run_id"])
            except ManagerError as error:
                if error.code != "unknown_run":
                    raise
                return {"version": VERSION, "status": "released"}
            if record["request"] != normalized or record.get("workspace") != workspace:
                raise ManagerError("run_conflict")
            if record["cleanup_status"] != "success":
                raise ManagerError("workspace_cleanup_unconfirmed")
            if record.get("admission_held"):
                record["admission_held"] = False
                self._save(record, finalizing=True)
            self.capacity.release(self.capacity.session(record["run_id"]))
            return {"version": VERSION, "status": "released"}

    @staticmethod
    def _validate_session_identity(request: dict[str, Any]) -> None:
        if not isinstance(request["session_id"], str) or not WORKSPACE_REF.fullmatch(
            request["session_id"]
        ):
            raise ManagerError("invalid_workspace_request", 400)
        try:
            validate_storage_id(request["project_id"])
        except ContractError as error:
            raise ManagerError("invalid_workspace_request", 400) from error

    @staticmethod
    def _validate_workspace(kind: str, request: dict[str, Any]) -> None:
        try:
            validate_mounted(kind, request)
        except ContractError as error:
            raise ManagerError("invalid_workspace_request", 400) from error

    def _mounted_status(self, record: dict) -> dict:
        status = {
            "version": VERSION,
            "session_id": record["run_id"],
            **{
                key: record[key]
                for key in (
                    "project_id",
                    "handle",
                    "fingerprint",
                    "state",
                    "collection_status",
                    "cleanup_status",
                    "errors",
                )
            },
        }
        if status["state"] == "reserved":
            status["state"] = "provisioning"
        if turn := record.get("mounted_turn"):
            status["run_id"] = turn["run_id"]
            status["errors"] = [*status["errors"], *turn.get("errors", [])]
        return status

    def _archive_path(self, record: dict, run_id: str) -> Path:
        return self.root / f"{record['run_id']}-{run_id}.mounted-turn"

    def _archived_turn(self, record: dict, run_id: str) -> dict | None:
        path = self._archive_path(record, run_id)
        if not path.exists():
            return None
        receipt = json.loads(path.read_text())
        status = receipt["status"]
        if (status["session_id"], status["run_id"], status["handle"]) != (
            record["run_id"],
            run_id,
            record["handle"],
        ):
            raise ManagerError("workspace_run_receipt_mismatch", 503)
        return receipt

    def _archive_turn(self, record: dict, previous: dict) -> None:
        receipt = {
            "status": self._mounted_status(record),
            "timeout_s": previous["timeout_s"],
            "collection": previous["collection"],
        }
        existing = self._archived_turn(record, previous["run_id"])
        if existing is not None:
            if existing != receipt:
                raise ManagerError("workspace_run_receipt_mismatch", 503)
            return
        try:
            path = self._archive_path(record, previous["run_id"])
            if previous.get("reserved_storage"):
                self.capacity.save(
                    self.capacity.turn(record["run_id"], previous["run_id"]),
                    path,
                    receipt,
                )
            else:
                atomic_json(path, receipt)
        except OSError:
            self.persistence_failed = True
            raise

    async def lookup_mounted(self, session_id: str, project: str) -> dict:
        self._validate_session_identity(
            {"session_id": session_id, "project_id": project}
        )
        self._check_project(project)
        async with self._session(session_id):
            record = self._load(session_id)
            if not record.get("workspace"):
                raise ManagerError("unknown_workspace", 404)
            status = self._mounted_status(record)
            if record["state"] in {"ready", "executing", "quiescing", "collected"}:
                if not await self._ready_sandbox_id(record):
                    status["state"] = "failed"
                    status["errors"] = [
                        *status["errors"],
                        {
                            "stage": "provision",
                            "code": "workspace_mount_lost",
                            "message": "Готовность /work не подтверждена",
                        },
                    ]
            return status

    async def fence_mounted_release(
        self, request: dict[str, Any], session_id: str
    ) -> dict:
        normalized, workspace = self._mounted_provision_request(request)
        if normalized["session_id"] != session_id:
            raise ManagerError("invalid_workspace_request", 400)
        self._check_project(normalized["project_id"])
        async with self._session(session_id):
            if self._path(session_id).exists():
                record = self._load(session_id)
                if (
                    record["request"] != normalized
                    or record.get("workspace") != workspace
                ):
                    raise ManagerError("run_conflict")
                if record["cleanup_status"] != "success":
                    await self._release_record(record)
            else:
                record = self._new_record(normalized)
                for role, kind in RESOURCE_TYPES.items():
                    name = docker_name(record["name"], role)
                    if await self.docker.inspect(kind, name) is not None:
                        raise ManagerError("workspace_cleanup_unconfirmed", 409)
                # Барьер сохраняется до ответа. Запоздавший provision читает
                # ту же запись под тем же lock и не создаёт окружение.
                record.update(
                    workspace=workspace, state="released", cleanup_status="success"
                )
                self._save(record)
            return self._mounted_status(record)

    def _mounted_run_record(
        self, handle: str, session_id: str, run_id: str, project: str
    ) -> dict:
        record = self._by_handle(handle, session_id, project)
        if not record.get("workspace"):
            raise ManagerError("unknown_workspace", 404)
        if (record.get("mounted_turn") or {}).get("run_id") != run_id:
            raise ManagerError("unknown_workspace_run", 404)
        return record

    def _mounted_run_request(
        self, request: dict[str, Any], handle: str, *, reserve: bool = False
    ) -> None:
        keys = {"version", "project_id", "session_id", "handle", "run_id"}
        if reserve:
            keys.add("timeout_s")
        self._validate_workspace("manager_turn", request)
        if request.keys() != keys or request["handle"] != handle:
            raise ManagerError("invalid_workspace_request", 400)
        self._validate_session_identity(request)

    async def reserve_mounted_run(self, request: dict[str, Any], handle: str) -> dict:
        self._mounted_run_request(request, handle, reserve=True)
        async with self._session(request["session_id"]):
            record = self._by_handle(
                handle, request["session_id"], request["project_id"]
            )
            if not record.get("workspace"):
                raise ManagerError("unknown_workspace", 404)
            run_id, timeout = request["run_id"], request["timeout_s"]
            previous = record.get("mounted_turn")
            if archived := self._archived_turn(record, run_id):
                if archived["timeout_s"] != timeout:
                    raise ManagerError("workspace_run_conflict")
                return archived["status"]
            if previous and previous["run_id"] == run_id:
                if previous["timeout_s"] != timeout:
                    raise ManagerError("workspace_run_conflict")
                return self._mounted_status(record)
            if self.closing or record["state"] in {"failed", "released"}:
                raise ManagerError("execution_cannot_replay")
            if self.persistence_failed:
                raise ManagerError("storage_budget_exceeded", 507)
            if previous is not None:
                collection = previous.get("collection", {})
                if (
                    record["state"] != "collected"
                    or collection.get("collection_status") != "complete"
                    or collection.get("writers_stopped") is not True
                    or (record["run_id"], previous["run_id"]) in self.mounted_executors
                ):
                    raise ManagerError("busy")
                # Сохраняем старый итог до замены текущего запуска. Повтор после
                # прерывания записи возвращает ту же квитанцию без нового exec.
                self._archive_turn(record, previous)
            elif record["state"] != "ready":
                raise ManagerError("execution_cannot_replay")
            if not await self._ready_sandbox_id(record):
                await self._fail_mounted(record, "workspace_mount_lost")
                raise ManagerError("workspace_mount_lost", 502)
            if self.persistence_failed:
                raise ManagerError("storage_budget_exceeded", 507)
            name = self.capacity.turn(record["run_id"], run_id)
            try:
                self.capacity.reserve(name, TURN_RESERVE_BYTES)
            except StorageBudgetExceeded as error:
                raise ManagerError("storage_budget_exceeded", 507) from error
            record.update(
                state="ready",
                collection_status="not_started",
                execution_started=False,
                mounted_turn={
                    "run_id": run_id,
                    "timeout_s": timeout,
                    "reserved_storage": True,
                },
            )
            try:
                self._save(record)
            except OSError:
                if (
                    self._load(record["run_id"]).get("mounted_turn")
                    != record["mounted_turn"]
                ):
                    self.capacity.release(name)
                raise
            if previous is not None:
                self.capacity.release(
                    self.capacity.turn(record["run_id"], previous["run_id"])
                )
            return self._mounted_status(record)

    def _mounted_collect_record(
        self, request: dict, handle: str
    ) -> tuple[dict, dict | None]:
        record = self._by_handle(handle, request["session_id"], request["project_id"])
        if not record.get("workspace"):
            raise ManagerError("unknown_workspace", 404)
        turn = record.get("mounted_turn") or {}
        if turn.get("run_id") == request["run_id"]:
            cached = turn.get("collection")
            if cached is None and record["state"] not in {
                "ready",
                "executing",
                "quiescing",
            }:
                raise ManagerError("workspace_run_not_collectable")
            return record, cached
        if archived := self._archived_turn(record, request["run_id"]):
            return record, archived["collection"]
        raise ManagerError("unknown_workspace_run", 404)

    async def collect_mounted_run(self, request: dict[str, Any], handle: str) -> dict:
        self._mounted_run_request(request, handle)
        pair = (request["session_id"], request["run_id"])
        async with self._session(request["session_id"]):
            record, cached = self._mounted_collect_record(request, handle)
            if cached is not None:
                return cached
            record["state"] = "quiescing"
            try:
                self._save(record)
            except OSError:
                pass  # При сбое журнала остановка писателей всё равно нужна.
            link = self.mounted_executors.get(pair)
            if link is not None:
                link.stop_requested.set()

        # CONNECT подтверждает завершение канала через callback, который сам
        # берёт lock той же сессии. Нельзя ждать этот callback внутри lock.
        if link is not None and link.entered.is_set():
            try:
                async with asyncio.timeout(10):
                    await link.drained.wait()
            except TimeoutError:
                pass  # Подтверждение проверяется под lock перед сбором.

        async with self._session(request["session_id"]):
            record, cached = self._mounted_collect_record(request, handle)
            if cached is not None:
                return cached
            turn = record["mounted_turn"]
            errors = turn.setdefault("errors", [])
            if link is not None and link.failure and link.failure not in errors:
                errors.append(link.failure)
            try:
                async with asyncio.timeout(34):
                    if record["execution_started"]:
                        if (
                            link is None
                            or not link.entered.is_set()
                            or not link.drained.is_set()
                            or self.mounted_executors.get(pair) is not link
                        ):
                            raise DockerError("mounted_executor_unconfirmed")
                        await self._quiesce_mounted(record)
                    elif not await self._ready_sandbox_id(record):
                        raise ManagerError("workspace_mount_lost", 502)
            except (DockerError, ManagerError, OSError, TimeoutError) as error:
                record.update(state="failed", collection_status="incomplete")
                code = (
                    "workspace_mount_lost"
                    if isinstance(error, ManagerError)
                    and error.code == "workspace_mount_lost"
                    else "writers_unconfirmed"
                )
                errors.append(
                    {
                        "stage": "collection",
                        "code": code,
                        "message": "Не подтверждена готовность /work"
                        if code == "workspace_mount_lost"
                        else "Остановка процессов записи не подтверждена",
                    }
                )
            else:
                record.update(state="collected", collection_status="complete")
                self.mounted_executors.pop(pair, None)
            collection = {
                **{
                    key: request[key]
                    for key in ("version", "project_id", "session_id", "run_id")
                },
                "collection_status": record["collection_status"],
                "writers_stopped": record["collection_status"] == "complete",
                "execution_started": record["execution_started"],
                "errors": [*record["errors"], *errors],
            }
            turn["collection"] = collection
            try:
                self._save(record)
            finally:
                if not collection["writers_stopped"]:
                    await self._release_record(record, terminal_state="failed")
            return collection

    async def release_mounted(self, request: dict[str, Any], handle: str) -> dict:
        self._validate_workspace("manager_release", request)
        if request["handle"] != handle:
            raise ManagerError("invalid_workspace_request", 400)
        self._validate_session_identity(request)
        async with self._session(request["session_id"]):
            record = self._by_handle(
                handle, request["session_id"], request["project_id"]
            )
            if not record.get("workspace"):
                raise ManagerError("unknown_workspace", 404)
            await self._release_record(record)
            return self._mounted_status(record)

    async def _provision(
        self, request: dict[str, Any], *, workspace: dict[str, str]
    ) -> dict:
        self._check_project(request["project_id"])
        async with self._session(request["session_id"]):
            record = self._admit_locked(request, workspace, hold_slot=False)
            if record["state"] != "reserved":
                if record["state"] == "ready" and not await self._ready_sandbox_id(
                    record
                ):
                    await self._fail_mounted(record, "workspace_mount_lost")
                return record
            if self.closing:
                raise ManagerError("manager_stopping", 503)
            if self.persistence_failed:
                raise ManagerError("storage_budget_exceeded", 507)
            try:
                self.capacity.require_free()
            except StorageBudgetExceeded as error:
                raise ManagerError("storage_budget_exceeded", 507) from error
            record["state"] = "provisioning"
            self._save(record)
            try:
                await self._create_mounted(record)
                record["state"] = "ready"
                self._save(record)
            except (DockerError, ManagerError, OSError, ValueError) as error:
                if isinstance(error, (DockerStorageError, OSError)):
                    await self._fail_mounted(record, "storage_budget_exceeded")
                    raise ManagerError("storage_budget_exceeded", 507) from error
                await self._fail_mounted(record, "provision_failed")
                raise ManagerError("provision_failed", 502) from error
            return record

    async def _fail_mounted(self, record: dict, code: str) -> None:
        record["state"] = "failed"
        record["errors"].append(
            {
                "stage": "provision",
                "code": code,
                "message": "Готовность /work не подтверждена",
            }
        )
        try:
            self._save(record)
        finally:
            await self._release_record(record, terminal_state="failed")

    def _new_record(self, request: dict) -> dict:
        return {
            "run_id": request["run_id"],
            "project_id": self.project,
            "handle": secrets.token_hex(24),
            "fingerprint": request["fingerprint"],
            "state": "provisioning",
            "collection_status": "not_started",
            "cleanup_status": "not_started",
            "errors": [],
            "request": request,
            "name": resource_name(self.project, request["run_id"]),
            "execution_started": False,
        }

    async def _create_mounted(self, record: dict) -> None:
        workspace = record["workspace"]
        volume_name = docker_name(record["name"], "workspace")
        driver = self.workspace_driver.name
        await self.docker.command(
            [
                "volume",
                "create",
                "--driver",
                driver,
                *self._label_args(record, "workspace"),
                "--opt",
                f"workspace_ref={workspace['workspace_ref']}",
                "--opt",
                f"mode={workspace['mode']}",
                volume_name,
            ]
        )
        if await self._owned(record, "workspace") is None:
            raise DockerError("workspace_volume_missing")
        readonly = ",readonly" if workspace["mode"] == "ro" else ""
        await self._start_container(
            record,
            [
                "--mount",
                f"type=volume,src={volume_name},dst=/work,volume-nocopy{readonly},"
                f"volume-driver={driver}",
            ],
        )
        sandbox_id = await self._ready_sandbox_id(record)
        if sandbox_id is None:
            raise DockerError("workspace_mount_unconfirmed")
        record["mounted_sandbox_id"] = sandbox_id

    async def _ready_sandbox_id(self, record: dict) -> str | None:
        volume = await self._owned(record, "workspace")
        if volume is None or (volume.get("Status") or {}).get("Ready") is not True:
            return None
        sandbox = await self._owned(record, "sandbox")
        if not (
            sandbox
            and (sandbox.get("State") or {}).get("Running") is True
            and (sandbox.get("State") or {}).get("Paused") is False
        ):
            return None

        sandbox_id = sandbox.get("Id")
        if (
            sandbox_id
            and sandbox_id == record.get("mounted_sandbox_id", sandbox_id)
            and any(
                mount.get("Destination") == "/work"
                and mount.get("Type") == "volume"
                and mount.get("Name") == volume["Name"]
                and mount.get("Driver") == self.workspace_driver.name
                and mount.get("RW") is (record["workspace"]["mode"] == "rw")
                for mount in sandbox["Mounts"]
            )
        ):
            return sandbox_id
        return None

    async def _start_container(self, record: dict, mounts: list[str]) -> None:
        await self.docker.command(
            [
                "create",
                "--pull=never",
                "--name",
                record["name"],
                *self._label_args(record, "sandbox"),
                *self.limits.docker_args(),
                "--user",
                SUPERVISOR_UID,
                "--env",
                "HOME=/nonexistent",
                "--env",
                "PATH=/usr/local/bin:/usr/bin:/bin",
                *mounts,
                "--entrypoint",
                PYTHON,
                self.image,
                "-I",
                "-S",
                "-c",
                self.helper,
                "idle",
            ]
        )
        await self.docker.command(
            ["start", record["name"]], timeout=ENGINE_RPC_TIMEOUT_S + 5
        )

    async def _writer_control(self, record: dict, sandbox_id: str, action: str) -> None:
        previous = await self._owned(record, "collector")
        if previous is not None:
            await self.docker.command(["rm", "-f", previous["Id"]])
        await self.docker.command(
            [
                "run",
                "--pull=never",
                "--name",
                docker_name(record["name"], "collector"),
                *self._label_args(record, "collector"),
                *self.limits.collector_args(),
                "--pid",
                "container:" + sandbox_id,
                "--entrypoint",
                PYTHON,
                self.image,
                "-I",
                "-S",
                "-c",
                self.helper,
                action,
            ]
        )
        await self.docker.command(["rm", docker_name(record["name"], "collector")])

    async def connect_mounted(
        self, handle: str, run_id: str, project: str, session_id: str
    ) -> MountedExecutor:
        async with self._session(session_id):
            record = self._mounted_run_record(handle, session_id, run_id, project)
            if self.persistence_failed:
                raise ManagerError("storage_budget_exceeded", 507)
            if (
                self.closing
                or record["state"] != "ready"
                or record["execution_started"]
            ):
                raise ManagerError("execution_cannot_replay")
            sandbox_id = await self._ready_sandbox_id(record)
            if sandbox_id is None:
                raise ManagerError("workspace_mount_lost", 502)
            if self.persistence_failed:
                raise ManagerError("storage_budget_exceeded", 507)
            marker = secrets.token_bytes(24)
            process = await self._start_executor(
                record,
                sandbox_id,
                [PYTHON, "-I", "-S", "-c", MOUNTED_EXEC_WRAPPER, marker.hex(), CODEX],
            )
            link = MountedExecutor(
                session_id, run_id, process, record["mounted_turn"]["timeout_s"]
            )
            self.mounted_executors[(session_id, run_id)] = link
            assert process.stdout is not None
            try:
                async with asyncio.timeout(8):
                    received_marker = await process.stdout.readexactly(len(marker))
            except (TimeoutError, asyncio.IncompleteReadError) as error:
                link.stop_requested.set()
                raise ManagerError("executor_entry_unconfirmed", 502) from error
            if received_marker != marker:
                link.stop_requested.set()
                raise ManagerError("executor_entry_unconfirmed", 502)
            link.entered.set()
            return link

    async def _start_executor(
        self, record: dict, sandbox_id: str, command: list[str]
    ) -> asyncio.subprocess.Process:
        record.update(state="executing", execution_started=True)
        self._save(record)
        return await self.docker.spawn(
            [
                "exec",
                "-i",
                "--user",
                AGENT_UID,
                "--workdir",
                "/work",
                sandbox_id,
                "/usr/bin/env",
                "-i",
                "HOME=/nonexistent",
                "PATH=/usr/local/bin:/usr/bin:/bin",
                *command,
            ]
        )

    async def close_mounted_executor(self, link: MountedExecutor) -> None:
        async with self._session(link.session_id):
            if (
                self.mounted_executors.get((link.session_id, link.run_id)) is link
                and not link.drained.is_set()
            ):
                if not await stop_group(link.process, timeout=3):
                    raise DockerError("relay_remains")
                link.drained.set()

    async def _quiesce_mounted(self, record: dict) -> None:
        sandbox_id = record.get("mounted_sandbox_id")
        if sandbox_id is None or await self._ready_sandbox_id(record) != sandbox_id:
            raise ManagerError("workspace_mount_lost", 502)
        try:
            await self.docker.command(["pause", sandbox_id], timeout=8)
            sandbox = await self._owned(record, "sandbox")
            if (
                sandbox is None
                or sandbox["Id"] != sandbox_id
                or sandbox["State"].get("Paused") is not True
            ):
                raise DockerError("sandbox_pause_unconfirmed")
            await self._writer_control(record, sandbox_id, "kill_frozen")
        finally:
            current = await self._owned(record, "sandbox")
            if (
                current
                and current["Id"] == sandbox_id
                and current["State"].get("Paused") is True
            ):
                await self.docker.command(["unpause", sandbox_id], timeout=8)
        if await self._ready_sandbox_id(record) != sandbox_id:
            raise ManagerError("workspace_mount_lost", 502)
        await self._writer_control(record, sandbox_id, "verify_quiescent")

    @staticmethod
    def _validate_cleanup_workspace(record: dict) -> None:
        workspace = record.get("workspace")
        if (
            not isinstance(workspace, dict)
            or workspace.get("mode") not in ("ro", "rw")
            or not isinstance(workspace.get("workspace_ref"), str)
            or not WORKSPACE_REF.fullmatch(workspace["workspace_ref"])
        ):
            # Без сохранённой привязки нельзя подтвердить очистку этой среды.
            raise ManagerError("workspace_cleanup_unconfirmed", 503)

    async def _release_record(
        self, record: dict, *, terminal_state: str = "released"
    ) -> None:
        if record["cleanup_status"] == "success":
            return
        self._validate_cleanup_workspace(record)
        turn = record.get("mounted_turn")
        pair = (record["run_id"], turn["run_id"]) if turn is not None else None
        link = self.mounted_executors.get(pair) if pair is not None else None
        if link is not None:
            link.stop_requested.set()
        try:
            for role, kind in RESOURCE_TYPES.items():
                info = await self._owned(record, role)
                if info:
                    remove = (
                        ["volume", "rm", info["Name"]]
                        if kind == "volume"
                        else ["rm", "-f", info["Id"]]
                    )
                    await self.docker.command(remove)
                    if await self._owned(record, role) is not None:
                        raise DockerError("resource_remains")
            if link is not None:
                if not link.drained.is_set() and not await stop_group(
                    link.process, timeout=3
                ):
                    raise DockerError("relay_remains")
                self.mounted_executors.pop(pair, None)
            record.update(state=terminal_state, cleanup_status="success")
        except (DockerError, OSError):
            record["cleanup_status"] = "failed"
            record["errors"].append(
                {
                    "stage": "cleanup",
                    "code": "cleanup_failed",
                    "message": "Удаление ресурсов не подтверждено",
                }
            )
        if record["cleanup_status"] == "success":
            self.unclean_workspaces.discard(record["run_id"])
        else:
            self.unclean_workspaces.add(record["run_id"])
        try:
            self._save(record, finalizing=True)
        except OSError:
            record["cleanup_status"] = "failed"
            self.unclean_workspaces.add(record["run_id"])
            record["errors"].append(
                {
                    "stage": "storage",
                    "code": "storage_budget_exceeded",
                    "message": "Ресурсы обработаны, но состояние очистки не удалось сохранить",
                }
            )
        if record["cleanup_status"] == "success":
            if turn:
                self.capacity.release(
                    self.capacity.turn(record["run_id"], turn["run_id"])
                )
            if not record.get("admission_held"):
                self.capacity.release(self.capacity.session(record["run_id"]))

    async def shutdown(self) -> None:
        self.closing = True
        async with asyncio.timeout(90), self._exclusive_lifecycle():
            pending = await self._cleanup_resources()
            if self.persistence_failed or pending:
                raise ManagerError("cleanup_failed", 503)
            await self.workspace_driver.stop()

    async def _recover_record(self, record: dict) -> None:
        async with asyncio.timeout(30):
            await self._release_record(record)

    async def _cleanup_resources(self) -> bool:
        from .recovery import discover_orphans

        failure: Exception | None = None
        unsaved, conflicts = [], {}
        try:
            unsaved, conflicts = await discover_orphans(self)
        except (DockerError, OSError) as error:
            failure = error
        if conflicts:
            failure = next(iter(conflicts.values()))

        async def cleanup_record(record: dict) -> None:
            nonlocal failure
            if record["run_id"] in conflicts or record["cleanup_status"] == "success":
                return
            try:
                await self._recover_record(record)
            except (ManagerError, OSError) as error:
                if failure is None:
                    failure = error

        for record in unsaved:
            await cleanup_record(record)
        for path in sorted(self.root.glob("*.json")):
            if path.stem in conflicts:
                continue
            try:
                record = self._read_cleanup_record(path)
            except ManagerError as error:
                if failure is None:
                    failure = error
                continue
            except FileNotFoundError:
                if failure is None:
                    failure = ManagerError("cleanup_failed", 503)
                continue
            await cleanup_record(record)
        pending = False
        retained = set()
        for path in sorted(self.root.glob("*.json")):
            try:
                record = self._read_cleanup_record(path)
            except (ManagerError, FileNotFoundError) as error:
                if failure is None:
                    failure = error
                continue
            session_id = record["run_id"]
            active = record["cleanup_status"] != "success"
            pending |= active
            if record.get("admission_held") or active:
                retained.add(self.capacity.session(session_id))
            if active and (turn := record.get("mounted_turn")):
                retained.add(self.capacity.turn(session_id, turn["run_id"]))
        if failure is not None:
            raise failure
        self.capacity.reclaim(retained)
        return pending

    async def recover(self) -> None:
        """Найти и удалить оставшиеся ресурсы проекта."""
        async with asyncio.timeout(90), self._exclusive_lifecycle():
            await self._cleanup_resources()

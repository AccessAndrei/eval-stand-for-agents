"""Полная кампания БАФ и проверяемая офлайн-сводка по отчётам v1."""

import argparse
import asyncio
import fcntl
import os
import re
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

from aiohttp import ClientError

from baf.runner.__main__ import _host_settings, _host_value
from baf.runner.campaign_results import (
    IDENTIFIER,
    MAX_TECHNICAL_RETRIES,
    CampaignError,
    attested_timeout_slot,
    continuation_tasks,
    export_jsonl,
    json_object,
    read_campaign,
    recovery_candidates,
    sha256,
    slots,
    summarize,
)
from baf.runner.catalog import (
    CatalogError,
    Task,
    _contained_path,
    _load_yaml,
    load_dataset,
)
from baf.runner.mounted_batch import MAX_JOBS, run_mounted_batch
from client.session import ClientError as MountedClientError
from client.session import MountedClient
from contracts import ContractError
from contracts.mounted import validate_mounted
from contracts.mounted_report import validate_course_model_evidence
from services.common.storage import Storage, atomic_json

ROOT = Path(__file__).resolve().parents[2]
COMMIT = re.compile(r"[a-f0-9]{40}")
ENV = re.compile(r"[A-Z_][A-Z0-9_]*")
IMAGE = re.compile(r"sha256:[a-f0-9]{64}")
LIMITS = {"nano_cpus", "memory_bytes", "pids", "tmpfs_bytes", "workspace_write_bytes"}
REPORT_REFERENCE = "PAIR/REPEAT/DATASET=PATH"
CLEANUP_SCOPES = {
    "compose_containers",
    "compose_networks",
    "compose_volumes",
    "owned_run_containers",
    "owned_run_volumes",
    "owned_workspace_plugins",
}
CONTINUATION_SOURCE_PATHS = {
    "baf/README.md",
    "baf/runner/campaign.py",
    "baf/runner/campaign_results.py",
}
PARALLEL_CONTINUATION_SOURCE_PATHS = CONTINUATION_SOURCE_PATHS | {
    "services/gateway/mounted_runs.py",
    "services/gateway/sessions.py",
    "services/sandbox_manager/tunnel.py",
}


def _gateway(value: object) -> str:
    if not isinstance(value, str) or any(c.isspace() for c in value):
        raise CampaignError("Пара требует URL Gateway")
    url = urlsplit(value)
    if (
        url.scheme not in {"http", "https"}
        or not url.hostname
        or url.username is not None
        or url.password is not None
        or url.query
        or url.fragment
        or url.path not in ("", "/")
    ):
        raise CampaignError("Требуется URL Gateway без пути и секретов")
    port = url.port
    if port == 0:
        raise CampaignError("Недопустимый порт Gateway")
    default_port = 80 if url.scheme == "http" else 443
    address = f"[{url.hostname}]" if ":" in url.hostname else url.hostname
    suffix = f":{port}" if port is not None and port != default_port else ""
    return f"{url.scheme}://{address}{suffix}"


def _validate_environment(evidence: object, pair_id: str) -> None:
    required = {
        "server_commit",
        "sandbox_image_id",
        "harness_image_id",
        "mount_type",
        "mount_version",
        "limits",
    }
    if not isinstance(evidence, dict) or set(evidence) != required:
        raise CampaignError(f"Некорректные поля сведений о среде для {pair_id}")
    for field, pattern in (
        ("server_commit", COMMIT),
        ("sandbox_image_id", IMAGE),
        ("harness_image_id", IMAGE),
    ):
        value = evidence[field]
        if not isinstance(value, str) or not pattern.fullmatch(value):
            raise CampaignError(f"Некорректный {field} для {pair_id}")
    version = evidence["mount_version"]
    if (
        evidence["mount_type"] != "fuse.sshfs"
        or not isinstance(version, str)
        or not 1 <= len(version.strip()) <= 128
        or not version.isprintable()
    ):
        raise CampaignError(
            f"Укажите тип fuse.sshfs и версию монтирования для {pair_id}"
        )
    limits = evidence["limits"]
    if (
        not isinstance(limits, dict)
        or set(limits) != LIMITS
        or any(type(limit) is not int or limit <= 0 for limit in limits.values())
    ):
        raise CampaignError(
            f"Нужны фактические положительные целые лимиты для {pair_id}"
        )


def _pairs(plan: dict, *, live: bool) -> list[dict]:
    minimum = 2 if live else 1
    pairs = plan.get("pairs")
    if (
        set(plan) != {"pairs"}
        or not isinstance(pairs, list)
        or not minimum <= len(pairs) <= 4
    ):
        raise CampaignError(
            f"В плане должны быть от {minimum} до 4 явно настроенных пар"
        )
    normalized = []
    identities = set()
    routes = set()
    ids = set()
    model_ratings = {}
    for pair in pairs:
        required = {"id", "profile", "harness_commit", "model_evidence"}
        optional = {"gateway", "token_env", "environment", "harness"}
        if (
            not isinstance(pair, dict)
            or not required <= pair.keys() <= required | optional
        ):
            raise CampaignError("Некорректные поля пары в плане")
        pair_id, commit = pair["id"], pair["harness_commit"]
        if (
            not isinstance(pair_id, str)
            or not IDENTIFIER.fullmatch(pair_id)
            or pair_id in ids
        ):
            raise CampaignError("Некорректный или повторяющийся ID пары")
        if not isinstance(commit, str) or not COMMIT.fullmatch(commit):
            raise CampaignError(f"Укажите 40-значный commit харнесса для {pair_id}")
        if live and "harness" not in pair:
            raise CampaignError(f"Укажите харнесс для {pair_id}")
        harness = pair.get("harness", "codex")
        if harness != "codex":
            raise CampaignError(f"Неизвестный харнесс у пары {pair_id}")
        validate_mounted("profile", pair["profile"])
        evidence = pair["model_evidence"]
        validate_course_model_evidence(evidence)
        if live and evidence["comparison"] != "exact":
            raise CampaignError(f"Точный рейтинг модели не подтверждён для {pair_id}")
        version = evidence["model_version"]
        rating = (
            evidence["intelligence_index"],
            evidence["comparison"],
            evidence["source"],
        )
        if live and model_ratings.setdefault(version, rating) != rating:
            raise CampaignError(f"В кампании расходятся данные индекса для {version}")
        identity = (harness, commit, version)
        if identity in identities:
            raise CampaignError(f"Дублируется пара харнесс + модель {pair_id}")
        identities.add(identity)
        ids.add(pair_id)
        token_env = pair.get("token_env", "CLIENT_TOKEN")
        if not isinstance(token_env, str) or not ENV.fullmatch(token_env):
            raise CampaignError(f"Укажите имя переменной токена для {pair_id}")
        gateway = _gateway(pair.get("gateway")) if live or "gateway" in pair else None
        if "environment" in pair:
            _validate_environment(pair["environment"], pair_id)
        route = (gateway, pair["profile"])
        if live and route in routes:
            raise CampaignError(f"Пары не могут использовать один маршрут {pair_id}")
        routes.add(route)
        normalized.append({**pair, "gateway": gateway, "token_env": token_env})
    if live:
        baselines = {
            (
                pair["model_evidence"]["baseline_model_version"],
                pair["model_evidence"]["baseline_intelligence_index"],
                pair["model_evidence"]["baseline_source"],
            )
            for pair in normalized
        }
        if len(baselines) != 1:
            raise CampaignError("У всех пар кампании должен быть общий порог")
    return normalized


def _select_pair(pairs: list[dict], selector: str) -> dict:
    matches = [
        pair
        for pair in pairs
        if selector
        in (pair["id"], f"{pair['harness']}+{pair['model_evidence']['model_version']}")
    ]
    if len(matches) != 1:
        raise CampaignError("Укажите однозначную пару по ID или харнесс+модель")
    return matches[0]


def _check_environments(pairs: list[dict], source: dict) -> None:
    common = None
    harnesses = {}
    for pair in pairs:
        evidence = pair.get("environment")
        if evidence is None:
            continue
        if (
            "client_commit" in source
            and evidence["server_commit"] != source["client_commit"]
        ):
            raise CampaignError(
                f"Commit сервера пары {pair['id']} отличается от клиента"
            )
        conditions = {
            key: value for key, value in evidence.items() if key != "harness_image_id"
        }
        if common is not None and conditions != common:
            raise CampaignError(f"Изменилась среда для пары {pair['id']}")
        common = conditions
        image = evidence["harness_image_id"]
        identity = (pair.get("harness", "codex"), pair["harness_commit"])
        if harnesses.setdefault(identity, image) != image:
            raise CampaignError(f"Изменился образ того же харнесса для {pair['id']}")


def _source_files() -> dict[str, str]:
    entries = subprocess.check_output(
        [
            "git",
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            "baf",
            "client",
            "config",
            "contracts",
            "docker",
            "services",
            "scripts",
            "docker-compose.yml",
            "pyproject.toml",
            "uv.lock",
        ],
        cwd=ROOT,
    ).split(b"\x00")
    files = {}
    for entry in sorted(set(entries) - {b""}):
        name = os.fsdecode(entry)
        path = ROOT / name
        if path.is_symlink():
            files[name] = sha256(os.fsencode(os.readlink(path)))
        elif path.is_file():
            files[name] = sha256(path.read_bytes())
    return files


def _source_digest(files: dict[str, str]) -> str:
    # Граница измерения - checkout клиента, который запускает раннер и чекеры.
    fingerprint = "\n".join(
        f"{files[name]} {name}" for name in sorted(files, key=os.fsencode)
    )
    return sha256(fingerprint.encode())


def _source() -> dict:
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    return {
        "client_commit": commit,
        "client_source_sha256": _source_digest(_source_files()),
    }


def _dataset_tasks(scope: str) -> dict[str, tuple[Task, ...]]:
    root = ROOT / "baf"
    index = _load_yaml(_contained_path(root, "datasets.yaml"))
    if (
        not index
        or "all" in index
        or any(not IDENTIFIER.fullmatch(name) for name in index)
    ):
        raise CampaignError("Некорректные имена наборов в datasets.yaml")
    paths = {
        label: _contained_path(root, path) for label, path in sorted(index.items())
    }
    if scope != "all" and scope not in paths:
        raise CampaignError(
            f"Неизвестный набор {scope}. Доступны all и {', '.join(paths)}"
        )
    return {
        label: load_dataset(path)
        for label, path in paths.items()
        if scope in ("all", label)
    }


def _manifest(
    plan: dict,
    scope: str,
    repeats: int,
    datasets: dict[str, tuple[Task, ...]],
    *,
    live: bool,
    jobs: int = 1,
    shared_environment: dict | None = None,
    technical_retries: int = 0,
    attempt_timeout: int | None = None,
) -> dict:
    pairs = _pairs(plan, live=live)
    if shared_environment is not None:
        if len({pair["gateway"] for pair in pairs}) != 1:
            raise CampaignError("Общая среда требует один Gateway для всех пар")
        if any("environment" in pair for pair in pairs):
            raise CampaignError("Укажите общую среду или среду в плане")
        for pair in pairs:
            _validate_environment(shared_environment, pair["id"])
            pair["environment"] = shared_environment
    if jobs > 1 and not all("environment" in pair for pair in pairs):
        raise CampaignError("Для параллельной кампании укажите среду всех пар")
    if repeats < 1:
        raise CampaignError("Число повторов должно быть положительным")
    source = _source() if live else {"verification": "offline_import_unverified"}
    _check_environments(pairs, source)
    return {
        "version": 1,
        **({"jobs": jobs} if jobs > 1 else {}),
        **({"technical_retries": technical_retries} if technical_retries else {}),
        **({"attempt_timeout_s": attempt_timeout} if attempt_timeout else {}),
        "mode": "live" if live else "offline",
        "scope": scope,
        "repeats": repeats,
        "pairs": pairs,
        "source": source,
        "datasets": {
            label: [
                {
                    "id": task.id,
                    "baf": task.baf,
                    "timeout_s": task.timeout_s,
                    "decomposition": _load_yaml(task.directory / "task.yaml").get(
                        "decomposition", []
                    ),
                }
                for task in tasks
            ]
            for label, tasks in datasets.items()
        },
    }


@contextmanager
def _locked(root: Path) -> Iterator[None]:
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / ".campaign.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise CampaignError(
                "С этой кампанией уже работает другой процесс"
            ) from error
        yield


def _load_state(root: Path, expected: dict | None) -> tuple[dict, str, dict]:
    manifest_path = root / "manifest.json"
    if not manifest_path.exists():
        if expected is None or (root / "reports.json").exists():
            raise CampaignError("Отсутствует манифест кампании")
        atomic_json(manifest_path, expected)
    raw = manifest_path.read_bytes()
    manifest = json_object(raw)
    if manifest.get("version") != 1 or (expected is not None and expected != manifest):
        raise CampaignError("План, исходники или параметры кампании изменились")
    digest = sha256(raw)
    path = root / "reports.json"
    if not path.exists():
        if expected is None:
            raise CampaignError("Реестр кампании отсутствует. Укажите исходный план.")
        _save_state(root, digest, {})
        return manifest, digest, {}
    state = json_object(path.read_bytes())
    if state.get("manifest_sha256") != digest:
        raise CampaignError("Изменились байты манифеста кампании")
    if not isinstance(state.get("reports"), dict):
        raise CampaignError("Некорректный реестр отчётов")
    return manifest, digest, state["reports"]


def _save_state(root: Path, digest: str, references: dict) -> None:
    atomic_json(
        root / "reports.json", {"manifest_sha256": digest, "reports": references}
    )


def _add_reference(root: Path, references: dict, slot: str, report_path: Path) -> dict:
    raw = report_path.read_bytes()
    reference = {
        "path": os.path.relpath(report_path.resolve(), root.resolve()),
        "sha256": sha256(raw),
    }
    return {**references, slot: [*references.get(slot, []), reference]}


def _campaign_summary(
    root: Path,
    manifest: dict,
    references: dict,
    continuations: tuple[dict, ...] = (),
) -> dict:
    result = summarize(root, manifest, references, continuations)
    if "jobs" in manifest:
        result["jobs"] = manifest["jobs"]
    if continuations:
        result["continuation"] = continuations[-1]
        if len(continuations) > 1:
            result["continuation_history"] = list(continuations)
    return result


def _write_summary(
    root: Path,
    manifest: dict,
    digest: str,
    references: dict,
    continuations: tuple[dict, ...] = (),
) -> dict:
    result = _campaign_summary(root, manifest, references, continuations)
    atomic_json(root / "summary.json", {**result, "manifest_sha256": digest})
    return result


def _import(
    root: Path,
    manifest: dict,
    digest: str,
    references: dict,
    values: list[str],
    continuations: tuple[dict, ...] = (),
    *,
    jsonl: Path | None = None,
) -> list[Path]:
    if values and manifest["mode"] != "offline":
        raise CampaignError("Импорт допустим в отдельной офлайн-кампании")
    planned = slots(manifest)
    for value in values:
        slot, separator, path = value.partition("=")
        if not separator or not path or slot not in planned:
            raise CampaignError(f"Формат --report: {REPORT_REFERENCE}")
        references = _add_reference(root, references, slot, Path(path))
    summary = _campaign_summary(root, manifest, references, continuations)
    paths = (
        export_jsonl(root, manifest, references, continuations, jsonl)
        if jsonl is not None
        else []
    )
    if jsonl is not None and not paths:
        raise CampaignError("Нет начатых попыток для выгрузки")
    if values:
        _save_state(root, digest, references)
    atomic_json(root / "summary.json", {**summary, "manifest_sha256": digest})
    return paths


def _continuation_record(raw: bytes, previous_phase_sha256: str | None = None) -> dict:
    record = json_object(raw)
    inherited = (
        {"previous_phase_sha256", "cleanup_proof"}
        if previous_phase_sha256 is not None
        else set()
    )
    if (
        set(record)
        != {
            "manifest_sha256",
            "slot",
            "task",
            "tasks",
            "previous_report",
            "previous_reports",
            "previous_registry_sha256",
            "source",
            "previous_source_file_sha256",
            "source_changes",
        }
        | inherited
        or record.get("previous_phase_sha256") != previous_phase_sha256
        or (inherited and not isinstance(record["cleanup_proof"], dict))
        or any(not isinstance(record[key], str) for key in ("slot", "task"))
        or not isinstance(record["tasks"], list)
        or any(not isinstance(task, str) for task in record["tasks"])
        or not isinstance(record["previous_report"], dict)
        or not isinstance(record["previous_reports"], dict)
        or any(
            not isinstance(refs, list) for refs in record["previous_reports"].values()
        )
        or not isinstance(record["source"], dict)
    ):
        raise CampaignError("Некорректная запись продолжения кампании")
    return record


def _read_continuations(root: Path) -> tuple[dict, ...]:
    first = root / "continuation.json"
    second = root / "continuation-2.json"
    if not first.exists():
        if second.exists():
            raise CampaignError("Нет первой фазы продолжения")
        return ()
    raw = first.read_bytes()
    record = _continuation_record(raw)
    if not second.exists():
        return (record,)
    return record, _continuation_record(second.read_bytes(), sha256(raw))


def _cleanup_proof(root: Path, path: Path, row: dict, environment: dict) -> dict:
    """Связать операторскую сверку очистки с выбранной попыткой и исходной сводкой."""
    raw = path.read_bytes()
    proof = json_object(raw)
    resources = proof.get("resources_zero")
    linked = proof.get("unchanged_diagnostics_sha256")
    teardown_at = proof.get("finished_at_msk")
    if (
        not isinstance(resources, dict)
        or set(resources) != CLEANUP_SCOPES
        or any(type(value) is not int or value != 0 for value in resources.values())
        or proof.get("no_active_containers") is not True
        or proof.get("sandbox_alias_unchanged") != environment.get("sandbox_image_id")
        or not environment.get("sandbox_image_id")
        or not isinstance(teardown_at, str)
        or not isinstance(linked, dict)
        or "summary.json" not in linked
    ):
        raise CampaignError("Не подтверждена очистка исходного стека")
    timestamp = datetime.fromisoformat(teardown_at)
    if timestamp.tzinfo is None or timestamp <= datetime.fromisoformat(
        row["finished_at"]
    ):
        raise CampaignError("Очистка должна быть подтверждена после остановки")
    diagnostics = []
    for name, digest in linked.items():
        if Path(name).name != name or not name.endswith(".json"):
            raise CampaignError("Ожидалось имя файла диагностики")
        artifact = (root if name == "summary.json" else path.parent) / name
        if artifact.is_symlink() or not artifact.is_file():
            raise CampaignError("Отсутствует исходный файл диагностики")
        content = artifact.read_bytes()
        if sha256(content) != digest:
            raise CampaignError("Изменился исходный файл диагностики")
        if name == "summary.json":
            continue
        diagnostic = json_object(content)
        run_resources = diagnostic.get("actual_run_scoped_resources")
        flags = diagnostic.get("report_flags")
        receipt = diagnostic.get("receipt")
        if (
            diagnostic.get("run_id") == row["run_id"]
            and diagnostic.get("session_id") == row["session_id"]
            and isinstance(run_resources, dict)
            and set(run_resources) == {"containers", "running", "volumes"}
            and all(
                type(value) is int and value == 0 for value in run_resources.values()
            )
            and isinstance(flags, dict)
            and set(flags)
            == {
                "harness_released",
                "native_continuation_safe",
                "writers_stopped",
                "proxy_closed",
                "continuation_ready",
            }
            and all(value is row["result"][key] for key, value in flags.items())
            and receipt
            == {
                "receipt_present": True,
                "phase": "failed",
                "cleanup_error": "harness_cleanup_unconfirmed",
                "snapshot_execution": "success",
                "snapshot_released": False,
                "snapshot_continuation_safe": True,
            }
            and all(
                type(receipt[key]) is bool
                for key in (
                    "receipt_present",
                    "snapshot_released",
                    "snapshot_continuation_safe",
                )
            )
            and diagnostic.get("client_cleanup_flags")
            == {
                key: row["cleanup"][key]
                for key in ("export_drained", "server_status", "tunnel_closed")
            }
        ):
            diagnostics.append(digest)
    if len(diagnostics) != 1:
        raise CampaignError("Диагностика не подтверждает остановку выбранной попытки")
    return {
        "attestation_sha256": sha256(raw),
        "diagnostic_sha256": diagnostics[0],
        "previous_summary_sha256": linked["summary.json"],
    }


def _authorize_continuation(
    root: Path,
    manifest: dict,
    digest: str,
    references: dict,
    selector: str,
    previous_source: Path,
    current_source: dict,
    continuations: tuple[dict, ...],
    cleanup_proof: Path | None,
) -> dict:
    slot, _, task = selector.rpartition("/")
    parallel = manifest.get("jobs", 1) > 1
    if bool(continuations) != (cleanup_proof is not None):
        raise CampaignError("Укажите --cleanup-proof только для второй фазы")
    if manifest["mode"] != "live" or not task:
        raise CampaignError("Продолжение требует исходной live-кампании")
    attempts, checks, _, observed = read_campaign(
        root, manifest, references, continuations
    )
    if parallel:
        prefix = list(slots(manifest))[: len(references)]
        if (
            continuations
            or not prefix
            or prefix[-1] != slot
            or set(prefix) != references.keys()
            or references.keys() - observed - {slot}
            or any(
                attempt_slot != slot and row["outcome"] not in {"passed", "failed"}
                for (attempt_slot, _), row in attempts.items()
            )
            or any(
                check["interrupted"] for entries in checks.values() for check in entries
            )
        ):
            raise CampaignError("Продолжение требует последнюю остановленную пачку")
    base_source = manifest["source"]
    if continuations:
        [first] = continuations
        if slot == first["slot"]:
            raise CampaignError("Эта пачка уже имеет разрешение на продолжение")
        if (
            len(references[first["slot"]]) != 2
            or first["slot"] not in observed
            or any(
                report_slot == first["slot"]
                and row["outcome"] not in {"passed", "failed"}
                for (report_slot, _), row in attempts.items()
            )
            or any(
                check["interrupted"] for entries in checks.values() for check in entries
            )
        ):
            raise CampaignError("Первая фаза продолжения не завершена")
        base_source = first["source"]
    if len(references.get(slot, [])) != 1:
        raise CampaignError("Продолжение требует одной зарегистрированной пачки")
    raw_proof = previous_source.read_bytes()
    proof = json_object(raw_proof)
    before = proof.get("campaign_files")
    after = _source_files()
    if (
        not isinstance(before, dict)
        or any(
            not isinstance(value, str) or re.fullmatch(r"[a-f0-9]{64}", value) is None
            for value in before.values()
        )
        or proof.get("source") != base_source
        or _source_digest(before) != base_source.get("client_source_sha256")
        or _source_digest(after) != current_source["client_source_sha256"]
        or current_source["client_commit"] != base_source["client_commit"]
    ):
        raise CampaignError("Не подтверждены исходники продолжения")
    changes = {
        name
        for name in before.keys() | after.keys()
        if before.get(name) != after.get(name)
    }
    allowed = (
        PARALLEL_CONTINUATION_SOURCE_PATHS if parallel else CONTINUATION_SOURCE_PATHS
    )
    if changes - allowed:
        raise CampaignError("Изменены файлы вне области продолжения кампании")
    [reference] = references[slot]
    report = json_object((root / reference["path"]).read_bytes())
    record = {
        "manifest_sha256": digest,
        "slot": slot,
        "task": task,
        "tasks": continuation_tasks(report, task, after_cleanup=bool(continuations)),
        "previous_report": reference,
        "previous_reports": references,
        "previous_registry_sha256": sha256((root / "reports.json").read_bytes()),
        "source": current_source,
        "previous_source_file_sha256": sha256(raw_proof),
        "source_changes": {
            name: {"before": before.get(name), "after": after.get(name)}
            for name in sorted(changes)
        },
    }
    if continuations:
        raw = (root / "continuation.json").read_bytes()
        if json_object(raw) != continuations[0]:
            raise CampaignError("Изменилась первая фаза продолжения")
        record["previous_phase_sha256"] = sha256(raw)
        row = next(row for row in report["tasks"] if row["task_id"] == task)
        record["cleanup_proof"] = _cleanup_proof(
            root, cleanup_proof, row, slots(manifest)[slot][0].get("environment", {})
        )
    atomic_json(
        root / ("continuation-2.json" if continuations else "continuation.json"), record
    )
    return record


def _live_report(directory: Path) -> Path | None:
    batches = [
        path for path in directory.iterdir() if re.fullmatch(r"[a-f0-9]{32}", path.name)
    ]
    if not batches:
        return None
    if len(batches) != 1 or not (batches[0] / "report.json").is_file():
        raise CampaignError(
            f"Слот {directory.name} содержит незавершённый или неоднозначный запуск"
        )
    return batches[0] / "report.json"


async def _run(
    root: Path,
    manifest: dict,
    digest: str,
    references: dict,
    datasets: dict[str, tuple[Task, ...]],
    tokens: dict[str, str],
    storage_limit: int,
    *,
    pair_id: str | None = None,
    continuations: tuple[dict, ...] = (),
) -> tuple[int, dict]:
    attempts, model_checks, _, observed_response_slots = read_campaign(
        root, manifest, references, continuations
    )
    continuation = continuations[-1] if continuations else None
    parallel = manifest.get("jobs", 1) > 1
    retry_limit = manifest.get("technical_retries", 0)
    retry_slot = None
    if continuation is not None and len(references[continuation["slot"]]) == 1:
        retry_slot = continuation["slot"]
        if not parallel and pair_id != retry_slot.split("/", 1)[0]:
            raise CampaignError("Сначала завершите пачку выбранного продолжения")
    source = manifest["source"] if continuation is None else continuation["source"]
    planned = slots(manifest)
    if not retry_limit and (pair_id is not None or parallel):
        pending_keys = (
            {(retry_slot, task) for task in continuation["tasks"]}
            if retry_slot is not None
            else set()
        )
        if (
            references.keys() - observed_response_slots - {retry_slot}
            or any(
                key not in pending_keys and row["outcome"] not in {"passed", "failed"}
                for key, row in attempts.items()
            )
            or any(
                check["interrupted"]
                for checks in model_checks.values()
                for check in checks
            )
        ):
            raise CampaignError("В кампании уже есть технический сбой")
    if pair_id is not None:
        if any(
            pair["id"] != pair_id
            and slot not in references
            and (root / "raw" / slot).exists()
            for slot, (pair, _) in planned.items()
        ):
            raise CampaignError("Другая пара содержит незарегистрированную пачку")
        planned = {
            slot: value for slot, value in planned.items() if value[0]["id"] == pair_id
        }
    storage = Storage(root, storage_limit)
    for slot, (pair, _) in planned.items():
        _, _, dataset = slot.split("/")
        retrying = slot == retry_slot
        while True:
            entries = references.get(slot, [])
            tasks = datasets[dataset]
            parent = root / ("continued" if retrying else "raw")
            if entries and retry_limit:
                rows = [
                    {"task_id": task.id, **attempts[slot, task.id]} for task in tasks
                ]
                pending = recovery_candidates(rows)
                report = json_object((root / entries[-1]["path"]).read_bytes())
                interrupted = report.get("interrupted")
                if (
                    interrupted
                    or pending is None
                    or (
                        not pending
                        and slot not in observed_response_slots
                        and not attested_timeout_slot(rows)
                    )
                ):
                    _write_summary(root, manifest, digest, references)
                    print(
                        f"Прогон остановлен после {slot}. Отчёт сохранён.",
                        file=sys.stderr,
                    )
                    return (130 if interrupted else 1), references
                if not pending or len(entries) > retry_limit:
                    break
                tasks = tuple(task for task in tasks if task.id in pending)
                parent = root / "retried" / str(len(entries))
            elif entries and not retrying:
                break
            if retrying:
                pending = set(continuation["tasks"])
                tasks = tuple(task for task in tasks if task.id in pending)
            directory = parent / slot
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            source_error = directory / "source-changed.json"
            if source_error.exists() or _source() != source:
                raise CampaignError(f"Исходники клиента изменились в слоте {slot}")
            path = _live_report(directory)
            if path is None:
                remaining = storage.limit - storage.used()
                if remaining <= 0:
                    raise CampaignError("Исчерпан бюджет хранения кампании")
                try:
                    path, _ = await run_mounted_batch(
                        MountedClient(pair["gateway"], tokens[pair["id"]]),
                        profile=pair["profile"],
                        results=directory,
                        tasks=tasks,
                        model_evidence=pair["model_evidence"],
                        storage_limit=remaining,
                        **({"jobs": manifest["jobs"]} if "jobs" in manifest else {}),
                        **({"allow_recovery": True} if retry_limit else {}),
                    )
                finally:
                    try:
                        after = _source()
                    except (OSError, subprocess.SubprocessError) as error:
                        atomic_json(source_error, {"error": type(error).__name__})
                        raise
                    if after != source:
                        atomic_json(source_error, after)
                        raise CampaignError(
                            f"Исходники клиента изменились в слоте {slot}"
                        )
            candidate = _add_reference(root, references, slot, path)
            attempts, _, _, observed_response_slots = read_campaign(
                root, manifest, candidate, continuations
            )
            references = candidate
            _save_state(root, digest, references)
            if retry_limit:
                continue
            report = json_object(path.read_bytes())
            response_unconfirmed = slot not in observed_response_slots
            if (
                report.get("interrupted")
                or any(
                    attempt["outcome"] not in {"passed", "failed"}
                    for (report_slot, _), attempt in attempts.items()
                    if report_slot == slot
                )
                or response_unconfirmed
            ):
                _write_summary(root, manifest, digest, references, continuations)
                detail = (
                    " Нет подтверждённого ответа модели."
                    if response_unconfirmed
                    else ""
                )
                print(
                    f"Прогон остановлен после {slot}.{detail} Отчёт сохранён.",
                    file=sys.stderr,
                )
                return (130 if report.get("interrupted") else 1), references
            break
    summary = _write_summary(root, manifest, digest, references, continuations)
    if (
        retry_limit
        and summary["schedule_complete"]
        and not summary["measurements_complete"]
    ):
        print(
            "Все запланированные попытки обработаны. "
            f"Не измерено после повторов: {summary['exhausted_technical_attempts']}. Отчёты сохранены.",
            file=sys.stderr,
        )
    unconfirmed_slots = planned.keys() - observed_response_slots
    if unconfirmed_slots:
        note = (
            "Таймауты учтены. Нет подтверждённого ответа модели в пачках "
            if retry_limit and summary["measurements_complete"]
            else "Нет подтверждённого ответа модели в пачках "
        )
        print(
            note + ", ".join(sorted(unconfirmed_slots)),
            file=sys.stderr,
        )
    if pair_id is not None:
        print(
            f"Пара {pair_id}. Слотов кампании с отчётами: "
            f"{summary['registered_slots']}/{summary['planned_slots']}."
        )
    complete = (
        summary["measurements_complete"]
        if retry_limit
        else not unconfirmed_slots
        and all(
            not pair["interrupted"]
            and not any(
                pair["metrics"][key] for key in ("technical", "not_started", "missing")
            )
            for pair in summary["pairs"]
            if pair_id is None or pair["id"] == pair_id
        )
    )
    return (0 if complete else 1), references


def _live_settings(pairs: list[dict]) -> tuple[dict[str, str], int]:
    settings = _host_settings()
    tokens = {}
    for pair in pairs:
        key = pair["token_env"]
        token = (
            _host_value(settings, key)
            if key == "CLIENT_TOKEN"
            else os.environ.get(key, "")
        )
        if not token:
            raise CampaignError(f"Отсутствует значение {key} для пары {pair['id']}")
        tokens[pair["id"]] = token
    return tokens, int(_host_value(settings, "RUNNER_STORAGE_BYTES") or "1000000000")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="Прогон и продолжение кампании")
    run.add_argument("plan", type=Path)
    run.add_argument("output", type=Path)
    run.add_argument("--pair", help="Запустить одну пару по ID или харнесс+модель")
    run.add_argument("--jobs", type=int, choices=range(1, MAX_JOBS + 1), default=1)
    run.add_argument(
        "--technical-retries",
        type=int,
        choices=range(MAX_TECHNICAL_RETRIES + 1),
        default=0,
    )
    run.add_argument(
        "--attempt-timeout",
        type=int,
        metavar="SECONDS",
        help="Общий таймаут попытки, от 1 до 600 секунд",
    )
    run.add_argument(
        "--environment", type=Path, help="Сведения об общей среде всех пар"
    )
    run.add_argument(
        "--continue-after",
        metavar="PAIR/REPEAT/DATASET/TASK",
        help="Явно продолжить после сбоя; при сбое очистки только после проверки стека",
    )
    run.add_argument(
        "--previous-source", type=Path, help="Сверка файлов исходного прогона"
    )
    run.add_argument(
        "--cleanup-proof", type=Path, help="Сверка очистки для второй фазы"
    )
    aggregate = commands.add_parser("aggregate", help="Офлайн-сводка и импорт отчётов")
    aggregate.add_argument("output", type=Path)
    aggregate.add_argument("--plan", type=Path)
    aggregate.add_argument(
        "--report", action="append", default=[], metavar=REPORT_REFERENCE
    )
    for command in (run, aggregate):
        command.add_argument(
            "--jsonl",
            nargs="?",
            type=Path,
            const=ROOT / "results/baf",
            help="Выгрузить попытки в JSONL по парам (каталог по умолчанию: results/baf)",
        )
        command.add_argument(
            "--scope", help="Имя набора из baf/datasets.yaml или all (по умолчанию)"
        )
        command.add_argument("--repeats", type=int, help="По умолчанию: 3")
    return parser


def main() -> int:
    args = _parser().parse_args()
    live = args.command == "run"
    try:
        jobs = args.jobs if live else 1
        parallel = jobs > 1
        technical_retries = args.technical_retries if live else 0
        attempt_timeout = args.attempt_timeout if live else None
        if attempt_timeout is not None and not 1 <= attempt_timeout <= 600:
            raise CampaignError("Таймаут попытки должен быть от 1 до 600 секунд")
        if technical_retries and (
            args.continue_after is not None or args.pair is not None
        ):
            raise CampaignError(
                "Автоматический повтор доступен для полного плана без --continue-after"
            )
        if args.plan is not None:
            plan = json_object(args.plan.read_bytes())
            scope = "all" if args.scope is None else args.scope
            repeats = 3 if args.repeats is None else args.repeats
            datasets = _dataset_tasks(scope)
            if attempt_timeout is not None:
                datasets = {
                    name: tuple(
                        replace(task, timeout_s=attempt_timeout) for task in tasks
                    )
                    for name, tasks in datasets.items()
                }
            shared_environment = (
                json_object(args.environment.read_bytes())
                if live and args.environment is not None
                else None
            )
            expected = _manifest(
                plan,
                scope,
                repeats,
                datasets,
                live=live,
                jobs=jobs,
                shared_environment=shared_environment,
                technical_retries=technical_retries,
                attempt_timeout=attempt_timeout,
            )
            if live:
                selected = expected["pairs"]
                if args.pair is not None:
                    selected = [_select_pair(selected, args.pair)]
                    args.pair = selected[0]["id"]
        else:
            if args.scope is not None or args.repeats is not None:
                raise CampaignError(
                    "Параметры датасета и повторов требуют нового плана"
                )
            expected = None
        if live and (args.continue_after is None) != (args.previous_source is None):
            raise CampaignError("Укажите --continue-after вместе с --previous-source")
        if live and args.cleanup_proof is not None and args.continue_after is None:
            raise CampaignError(
                "--cleanup-proof допустим только вместе с --continue-after"
            )
        with _locked(args.output):
            continuations = _read_continuations(args.output)
            if live and (args.continue_after is not None or continuations):
                if parallel and (
                    args.pair is not None or args.cleanup_proof is not None
                ):
                    raise CampaignError(
                        "Параллельное продолжение требует весь план и подтверждённую очистку"
                    )
                if not parallel and args.pair is None:
                    raise CampaignError("Для продолжения укажите --pair")
                old = json_object((args.output / "manifest.json").read_bytes())
                current_source = expected["source"]
                expected = {**expected, "source": old["source"]}
            manifest, digest, references = _load_state(args.output, expected)
            if any(phase["manifest_sha256"] != digest for phase in continuations):
                raise CampaignError("Сменился исходный манифест продолжения")
            paths = []
            if live:
                if parallel and continuations and args.continue_after is not None:
                    phase = continuations[0]
                    if (
                        len(continuations) != 1
                        or args.continue_after != f"{phase['slot']}/{phase['task']}"
                        or sha256(args.previous_source.read_bytes())
                        != phase["previous_source_file_sha256"]
                    ):
                        raise CampaignError("Изменены основания продолжения кампании")
                elif args.continue_after is not None:
                    if len(continuations) == 2:
                        raise CampaignError("Вторая фаза продолжения уже разрешена")
                    if (
                        not parallel
                        and args.continue_after.split("/", 1)[0] != args.pair
                    ):
                        raise CampaignError("Продолжение указано для другой пары")
                    record = _authorize_continuation(
                        args.output,
                        manifest,
                        digest,
                        references,
                        args.continue_after,
                        args.previous_source,
                        current_source,
                        continuations,
                        args.cleanup_proof,
                    )
                    continuations = (*continuations, record)
                if continuations and continuations[-1]["source"] != current_source:
                    raise CampaignError("Исходники продолжения изменились")
                tokens, storage_limit = _live_settings(selected)
                status, references = asyncio.run(
                    _run(
                        args.output,
                        manifest,
                        digest,
                        references,
                        datasets,
                        tokens,
                        storage_limit,
                        pair_id=args.pair,
                        continuations=continuations,
                    )
                )
                if args.jsonl is not None:
                    paths = export_jsonl(
                        args.output, manifest, references, continuations, args.jsonl
                    )
            else:
                paths = _import(
                    args.output,
                    manifest,
                    digest,
                    references,
                    args.report,
                    continuations,
                    jsonl=args.jsonl,
                )
                status = 0
            for path in paths:
                print(f"Результаты пары: {path.resolve()}")
    except (CampaignError, CatalogError, ContractError) as error:
        print(f"Ошибка кампании: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
    except (
        ClientError,
        MountedClientError,
        subprocess.SubprocessError,
        OSError,
        ValueError,
        RuntimeError,
    ) as error:
        print(f"Кампания остановлена: {type(error).__name__}", file=sys.stderr)
        return 2
    print(f"Сводка: {(args.output / 'summary.json').resolve()}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())

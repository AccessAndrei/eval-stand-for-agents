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
from pathlib import Path
from urllib.parse import urlsplit

from aiohttp import ClientError

from baf.runner.__main__ import _host_settings, _host_value
from baf.runner.campaign_results import (
    CampaignError,
    json_object,
    read_campaign,
    sha256,
    slots,
    summarize,
)
from baf.runner.catalog import CatalogError, Task, _load_yaml, load_dataset
from baf.runner.mounted_batch import run_mounted_batch
from client.session import ClientError as MountedClientError
from client.session import MountedClient
from contracts import ContractError
from contracts.mounted import validate_mounted
from contracts.mounted_report import validate_course_model_evidence
from services.common.storage import Storage, atomic_json

ROOT = Path(__file__).resolve().parents[2]
DATASETS = {"course": "catalog.yaml", "own": "own.yaml"}
PAIR_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
COMMIT = re.compile(r"[a-f0-9]{40}")
ENV = re.compile(r"[A-Z_][A-Z0-9_]*")
IMAGE = re.compile(r"sha256:[a-f0-9]{64}")
LIMITS = {"nano_cpus", "memory_bytes", "pids", "tmpfs_bytes", "workspace_write_bytes"}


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
        or not minimum <= len(pairs) <= 3
    ):
        raise CampaignError(f"В плане должны быть {minimum}–3 явно настроенные пары")
    normalized = []
    identities = set()
    routes = set()
    ids = set()
    for pair in pairs:
        required = {"id", "profile", "harness_commit", "model_evidence"}
        optional = {"gateway", "token_env", "environment"}
        if (
            not isinstance(pair, dict)
            or not required <= pair.keys() <= required | optional
        ):
            raise CampaignError("Некорректные поля пары в плане")
        pair_id, commit = pair["id"], pair["harness_commit"]
        if (
            not isinstance(pair_id, str)
            or not PAIR_ID.fullmatch(pair_id)
            or pair_id in ids
        ):
            raise CampaignError("Некорректный или повторяющийся ID пары")
        if not isinstance(commit, str) or not COMMIT.fullmatch(commit):
            raise CampaignError(f"Укажите 40-значный commit харнесса для {pair_id}")
        validate_mounted("profile", pair["profile"])
        evidence = pair["model_evidence"]
        validate_course_model_evidence(evidence)
        identity = (commit, evidence["model_version"])
        if identity in identities:
            raise CampaignError(f"Дублируется пара харнесс + модель {pair_id}")
        identities.add(identity)
        ids.add(pair_id)
        if live and (
            evidence["comparison"] != "exact"
            or evidence["intelligence_index"] < evidence["baseline_intelligence_index"]
        ):
            raise CampaignError(f"Допуск модели не подтверждён для {pair_id}")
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
    return normalized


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
        if harnesses.setdefault(pair["harness_commit"], image) != image:
            raise CampaignError(f"Изменился образ того же харнесса для {pair['id']}")


def _source() -> dict:
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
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
    # Граница измерения - checkout клиента, который запускает раннер и чекеры.
    fingerprint = "\n".join(f"{digest} {path}" for path, digest in files.items())
    return {
        "client_commit": commit,
        "client_source_sha256": sha256(fingerprint.encode()),
    }


def _dataset_tasks(scope: str) -> dict[str, tuple[Task, ...]]:
    return {
        label: load_dataset(ROOT / "baf" / path)
        for label, path in DATASETS.items()
        if scope in ("all", label)
    }


def _manifest(
    plan: dict,
    scope: str,
    repeats: int,
    datasets: dict[str, tuple[Task, ...]],
    *,
    live: bool,
) -> dict:
    pairs = _pairs(plan, live=live)
    if repeats < 1:
        raise CampaignError("Число повторов должно быть положительным")
    source = _source() if live else {"verification": "offline_import_unverified"}
    _check_environments(pairs, source)
    return {
        "version": 1,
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


def _write_summary(root: Path, manifest: dict, digest: str, references: dict) -> dict:
    result = summarize(root, manifest, references)
    atomic_json(root / "summary.json", {**result, "manifest_sha256": digest})
    return result


def _import(
    root: Path, manifest: dict, digest: str, references: dict, values: list[str]
) -> dict:
    if values and manifest["mode"] != "offline":
        raise CampaignError("Импорт допустим в отдельной офлайн-кампании")
    planned = slots(manifest)
    for value in values:
        slot, separator, path = value.partition("=")
        if not separator or not path or slot not in planned:
            raise CampaignError("Формат --report: PAIR/REPEAT/course|own=PATH")
        references = _add_reference(root, references, slot, Path(path))
    summary = summarize(root, manifest, references)
    _save_state(root, digest, references)
    atomic_json(root / "summary.json", {**summary, "manifest_sha256": digest})
    return summary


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
) -> int:
    read_campaign(root, manifest, references)
    storage = Storage(root, storage_limit)
    for slot, (pair, _) in slots(manifest).items():
        if slot in references:
            continue
        directory = root / "raw" / slot
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        source_error = directory / "source-changed.json"
        if source_error.exists() or _source() != manifest["source"]:
            raise CampaignError(f"Исходники клиента изменились в слоте {slot}")
        path = _live_report(directory)
        if path is None:
            _, _, dataset = slot.split("/")
            remaining = storage.limit - storage.used()
            if remaining <= 0:
                raise CampaignError("Исчерпан бюджет хранения кампании")
            try:
                path, _ = await run_mounted_batch(
                    MountedClient(pair["gateway"], tokens[pair["id"]]),
                    profile=pair["profile"],
                    results=directory,
                    tasks=datasets[dataset],
                    model_evidence=pair["model_evidence"],
                    storage_limit=remaining,
                )
            finally:
                try:
                    after = _source()
                except (OSError, subprocess.SubprocessError) as error:
                    atomic_json(source_error, {"error": type(error).__name__})
                    raise
                if after != manifest["source"]:
                    atomic_json(source_error, after)
                    raise CampaignError(f"Исходники клиента изменились в слоте {slot}")
        candidate = _add_reference(root, references, slot, path)
        attempts, _, _ = read_campaign(root, manifest, candidate)
        references = candidate
        _save_state(root, digest, references)
        report = json_object(path.read_bytes())
        if (
            report.get("interrupted")
            or any(
                attempt["outcome"] not in {"passed", "failed"}
                for (report_slot, _), attempt in attempts.items()
                if report_slot == slot
            )
            or report["course_model_status"]["status"] != "confirmed"
        ):
            _write_summary(root, manifest, digest, references)
            print(f"Прогон остановлен после {slot}. Отчёт сохранён.", file=sys.stderr)
            return 130 if report.get("interrupted") else 1
    summary = _write_summary(root, manifest, digest, references)
    return (
        0
        if all(
            pair["model_status"] == "confirmed"
            and not pair["interrupted"]
            and not any(
                pair["metrics"][key] for key in ("technical", "not_started", "missing")
            )
            for pair in summary["pairs"]
        )
        else 1
    )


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
    aggregate = commands.add_parser("aggregate", help="Офлайн-сводка и импорт отчётов")
    aggregate.add_argument("output", type=Path)
    aggregate.add_argument("--plan", type=Path)
    aggregate.add_argument("--report", action="append", default=[])
    for command in (run, aggregate):
        command.add_argument(
            "--scope", choices=("all", *DATASETS), help="По умолчанию: all"
        )
        command.add_argument("--repeats", type=int, help="По умолчанию: 3")
    return parser


def main() -> int:
    args = _parser().parse_args()
    live = args.command == "run"
    try:
        if args.plan is not None:
            plan = json_object(args.plan.read_bytes())
            scope = args.scope or "all"
            repeats = 3 if args.repeats is None else args.repeats
            datasets = _dataset_tasks(scope)
            expected = _manifest(plan, scope, repeats, datasets, live=live)
        else:
            if args.scope is not None or args.repeats is not None:
                raise CampaignError(
                    "Параметры датасета и повторов требуют нового плана"
                )
            expected = None
        with _locked(args.output):
            manifest, digest, references = _load_state(args.output, expected)
            if live:
                tokens, storage_limit = _live_settings(manifest["pairs"])
                status = asyncio.run(
                    _run(
                        args.output,
                        manifest,
                        digest,
                        references,
                        datasets,
                        tokens,
                        storage_limit,
                    )
                )
            else:
                _import(args.output, manifest, digest, references, args.report)
                status = 0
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

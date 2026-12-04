"""Проверка сырых отчётов и расчёт матрицы кампании без доступа к серверу."""

import hashlib
import json
from collections import Counter
from pathlib import Path
from statistics import median, pstdev
from typing import Any

from contracts.mounted_report import validate_mounted_report

from .mounted_batch import _run_error

STATUS = ("passed", "failed", "technical", "not_started", "missing")
Attempt = dict[str, Any]


class CampaignError(ValueError):
    """Нарушение плана кампании или целостности артефактов."""


def _unique_keys(items: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, entry in items:
        if key in value:
            raise CampaignError("Ключ JSON повторён")
        value[key] = entry
    return value


def json_object(raw: bytes) -> dict[str, Any]:
    value = json.loads(raw, object_pairs_hook=_unique_keys)
    if not isinstance(value, dict):
        raise CampaignError("Ожидался объект JSON")
    return value


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def slots(manifest: dict) -> dict[str, tuple[dict, list[dict]]]:
    return {
        f"{pair['id']}/{repeat}/{dataset}": (pair, tasks)
        for repeat in range(1, manifest["repeats"] + 1)
        for pair in manifest["pairs"]
        for dataset, tasks in manifest["datasets"].items()
    }


def _outcome(row: dict) -> str:
    if row["run_id"] is None:
        return "not_started"
    result = row["result"]
    if (
        result is None
        or row["cleanup_status"] != "success"
        or row["errors"]
        or _run_error(result) is not None
    ):
        return "technical"
    status = row["checker_status"]
    return status if status in {"passed", "failed"} else "technical"


def _add_attempt(attempts: dict, key: tuple[str, str], entry: Attempt) -> None:
    previous = attempts.get(key)
    if previous is None:
        attempts[key] = entry
        return
    if (previous["outcome"] == "not_started") == (entry["outcome"] == "not_started"):
        raise CampaignError(f"Дублируется попытка {key[0]}/{key[1]}")
    if previous["outcome"] == "not_started":
        attempts[key] = entry


def _check_runtime(seen: dict, key: str, values: dict) -> None:
    if seen.setdefault(key, values) != values:
        raise CampaignError(f"Изменилась конфигурация {key}")


def _observe_runtime(
    pair: dict, result: dict, runtime: dict, images: dict, providers: dict
) -> None:
    evidence = pair["model_evidence"]
    for field in ("model", "observed_model"):
        if result.get(field) not in (None, evidence["model_version"]):
            raise CampaignError(f"Другая модель у пары {pair['id']}")
    provenance = result["provenance"]
    if provenance["origin"] != "unavailable":
        if provenance["commit"] != pair["harness_commit"]:
            raise CampaignError(f"Другой commit харнесса у пары {pair['id']}")
        _check_runtime(images, pair["harness_commit"], provenance)
        _check_runtime(runtime, "sandbox", {"architecture": provenance["architecture"]})
    snapshot = result["provider_snapshot"]
    if snapshot is not None:
        _check_runtime(providers, pair["id"], snapshot)
        limits = {
            field: snapshot[field]
            for field in (
                "protocol",
                "timeout_s",
                "output_limit",
                "budget_mode",
                "budget_mechanism",
            )
        }
        limits["token_limit"] = result["tokens"]["limit"]
        _check_runtime(runtime, "model_limits", limits)


def read_campaign(
    root: Path, manifest: dict, references: dict
) -> tuple[dict, dict, dict]:
    """Проверить хеши, соответствие плану и уникальность фактических попыток."""
    expected = slots(manifest)
    if set(references) - set(expected):
        raise CampaignError("Ссылка на отчёт вне плана кампании")
    attempts: dict[tuple[str, str], Attempt] = {}
    batches: set[str] = set()
    identities: dict[str, set[str]] = {"run_id": set(), "session_id": set()}
    model_checks: dict[str, list[dict]] = {pair["id"]: [] for pair in manifest["pairs"]}
    runtime: dict = {}
    images: dict = {}
    providers: dict = {}
    for slot, entries in references.items():
        pair, tasks = expected[slot]
        task_ids = {task["id"] for task in tasks}
        if not isinstance(entries, list) or not entries:
            raise CampaignError(f"Некорректные ссылки для {slot}")
        for reference in entries:
            if (
                not isinstance(reference, dict)
                or set(reference) != {"path", "sha256"}
                or not isinstance(reference["path"], str)
                or not isinstance(reference["sha256"], str)
            ):
                raise CampaignError(f"Некорректная ссылка для {slot}")
            raw = (root / reference["path"]).read_bytes()
            if sha256(raw) != reference["sha256"]:
                raise CampaignError(f"Изменились байты исходного отчёта {slot}")
            report = json_object(raw)
            validate_mounted_report(report)
            if report.get("mode") or report["provider_profile"] != pair["profile"]:
                raise CampaignError(
                    f"Отчёт качества или профиль не соответствует {slot}"
                )
            if report["batch_id"] in batches:
                raise CampaignError(f"Повторно указан исходный отчёт {slot}")
            batches.add(report["batch_id"])
            reported = [row["task_id"] for row in report["tasks"]]
            if set(reported) - task_ids or (
                manifest["mode"] == "live"
                and reported != [task["id"] for task in tasks]
            ):
                raise CampaignError(f"Задачи отчёта не соответствуют {slot}")
            model = report["course_model_status"]
            evidence = {k: v for k, v in model.items() if k not in {"status", "reason"}}
            if "source" in model and evidence != pair["model_evidence"]:
                raise CampaignError(f"Данные допуска модели не соответствуют {slot}")
            model_checks[pair["id"]].append(
                {
                    "report": reference["path"],
                    "status": model["status"],
                    "reason": model.get("reason"),
                    "interrupted": report.get("interrupted", False),
                }
            )
            for row in report["tasks"]:
                for field, seen in identities.items():
                    value = row[field]
                    if value is not None:
                        if value in seen:
                            raise CampaignError(f"Повторяется {field} в {slot}")
                        seen.add(value)
                result = row["result"]
                if result is not None:
                    _observe_runtime(pair, result, runtime, images, providers)
                entry = {
                    "report": reference["path"],
                    "batch_id": report["batch_id"],
                    "run_id": row["run_id"],
                    "outcome": _outcome(row),
                    "checker_status": row["checker_status"],
                    "checker_reason": row["checker_reason"],
                    "skip_reason": row["skip_reason"],
                    "duration_s": result["duration_s"] if result is not None else None,
                    "attempt_duration_s": row["duration_s"],
                    "tokens": result["tokens"]["actual"]
                    if result is not None
                    else None,
                    "runtime_evidence": (
                        result is not None
                        and result["provenance"]["origin"] != "unavailable"
                        and result["provider_snapshot"] is not None
                        and result.get("observed_model")
                        == pair["model_evidence"]["model_version"]
                    ),
                }
                _add_attempt(attempts, (slot, row["task_id"]), entry)
    attestations = {
        pair["id"]: pair["environment"]
        for pair in manifest["pairs"]
        if "environment" in pair
    }
    attested = manifest["mode"] == "live" and len(attestations) == len(
        manifest["pairs"]
    )
    return (
        attempts,
        model_checks,
        {
            "verification": "operator_attested" if attested else "unconfirmed",
            "operator_attestations": attestations,
            "reported_architecture": runtime.get("sandbox"),
            "model_limits": runtime.get("model_limits"),
            "codex_source_images": images,
            "providers": providers,
            "not_reported_by_v1": [
                "deployed_service_revision",
                "deployed_harness_container_image_digest",
                "per_run_sandbox_container_image_digest",
                "per_run_mount_configuration",
                "applied_sandbox_resource_limits",
            ],
        },
    )


def _distribution(values: list[float]) -> dict:
    return {
        "n": len(values),
        "sum": sum(values),
        "median": median(values) if values else None,
        "min": min(values, default=None),
        "max": max(values, default=None),
        "stddev": pstdev(values) if len(values) > 1 else None,
    }


def _metrics(rows: list[Attempt]) -> dict:
    counts = Counter(row["outcome"] for row in rows)
    evaluated = counts["passed"] + counts["failed"]
    started = [row for row in rows if row["outcome"] not in {"not_started", "missing"}]
    tokens = [row["tokens"] for row in started if row["tokens"] is not None]
    durations = [row["duration_s"] for row in started if row["duration_s"] is not None]
    return {
        "planned": len(rows),
        **{status: counts[status] for status in STATUS},
        "pass_rate_evaluated": counts["passed"] / evaluated if evaluated else None,
        "pass_rate_planned": counts["passed"] / len(rows) if rows else None,
        "duration_s": _distribution(durations),
        "tokens": _distribution(tokens),
        "unknown_usage": len(started) - len(tokens),
    }


def _basis(rows: list[Attempt]) -> list[dict]:
    basis = []
    for composite in (row for row in rows if row["decomposition"]):
        repeat_rows = [row for row in rows if row["repeat"] == composite["repeat"]]
        prerequisites = {
            baf: [row["outcome"] for row in repeat_rows if row["baf"] == baf]
            for baf in composite["decomposition"]
        }
        confirmed = all(
            outcomes and all(status == "passed" for status in outcomes)
            for outcomes in prerequisites.values()
        )
        outcome = composite["outcome"]
        verdict = (
            {"passed": "supported", "failed": "counterexample"}.get(
                outcome, "inconclusive"
            )
            if confirmed
            else "inconclusive"
        )
        basis.append(
            {
                "task_id": composite["task_id"],
                "repeat": composite["repeat"],
                "prerequisites": {
                    baf: dict(Counter(outcomes))
                    for baf, outcomes in prerequisites.items()
                },
                "composite_outcome": outcome,
                "verdict": verdict,
            }
        )
    return basis


def summarize(root: Path, manifest: dict, references: dict) -> dict:
    attempts, checks, environment = read_campaign(root, manifest, references)
    pairs = []
    for pair in manifest["pairs"]:
        pair_id = pair["id"]
        rows = []
        for slot, (planned_pair, tasks) in slots(manifest).items():
            if planned_pair["id"] != pair_id:
                continue
            _, repeat, dataset = slot.split("/")
            for task in tasks:
                entry = attempts.get((slot, task["id"]), {"outcome": "missing"})
                rows.append(
                    {
                        "task_id": task["id"],
                        "repeat": int(repeat),
                        "dataset": dataset,
                        "baf": task["baf"],
                        "decomposition": task["decomposition"],
                        **entry,
                    }
                )
        metrics = _metrics(rows)
        model_confirmed = bool(checks[pair_id]) and all(
            check["status"] == "confirmed" for check in checks[pair_id]
        )
        interrupted = any(check["interrupted"] for check in checks[pair_id])
        all_evaluated = not any(
            metrics[key] for key in ("technical", "not_started", "missing")
        )
        complete_model_qualified = (
            model_confirmed
            and not interrupted
            and all_evaluated
            and all(row.get("runtime_evidence") for row in rows)
            and manifest["mode"] == "live"
            and manifest["scope"] == "all"
            and manifest["repeats"] >= 3
        )
        groups = sorted({row["baf"] for row in rows})
        pairs.append(
            {
                "id": pair_id,
                "model_status": "confirmed" if model_confirmed else "unconfirmed",
                "model_evidence": pair["model_evidence"],
                "report_model_checks": checks[pair_id],
                "interrupted": interrupted,
                "complete_model_qualified": complete_model_qualified,
                "countable": complete_model_qualified
                and environment["verification"] == "operator_attested",
                "metrics": metrics,
                "by_baf": {
                    group: _metrics([row for row in rows if row["baf"] == group])
                    for group in groups
                },
                "by_repeat": {
                    str(repeat): _metrics(
                        [row for row in rows if row["repeat"] == repeat]
                    )
                    for repeat in range(1, manifest["repeats"] + 1)
                },
                "basis": _basis(rows),
                "attempts": rows,
            }
        )
    return {
        "version": 1,
        "scope": manifest["scope"],
        "repeats": manifest["repeats"],
        "source": manifest["source"],
        "environment": environment,
        "registered_slots": len(references),
        "planned_slots": len(slots(manifest)),
        "model_confirmed_pairs": sum(
            pair["model_status"] == "confirmed" for pair in pairs
        ),
        "complete_model_qualified_pairs": sum(
            pair["complete_model_qualified"] for pair in pairs
        ),
        "countable_pairs": sum(pair["countable"] for pair in pairs),
        "pairs": pairs,
    }

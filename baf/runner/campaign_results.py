"""Проверка сырых отчётов и расчёт матрицы кампании без доступа к серверу."""

import hashlib
import json
import os
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from statistics import median, pstdev
from tempfile import NamedTemporaryFile
from typing import Any

from contracts.mounted_report import validate_mounted_report
from services.common.storage import encode

from .mounted_batch import _run_error, measured_timeout, recoverable_failure

STATUS = ("passed", "failed", "technical", "not_started", "missing")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
Attempt = dict[str, Any]
MAX_TECHNICAL_RETRIES = 2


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


def recovery_candidates(rows: list[Attempt]) -> list[str] | None:
    pending = []
    for row in rows:
        if row.get("recoverable"):
            pending.append(row["task_id"])
        elif row["outcome"] not in {"passed", "failed"}:
            return None
    return pending


def attested_timeout_slot(rows: list[Attempt]) -> bool:
    return any(row.get("measured_timeout") for row in rows) and all(
        row.get("measured_timeout") or row["runtime_evidence"] for row in rows
    )


def _physical_executions(rows: list[dict], *, retried: bool) -> dict[str, int]:
    started = [row for row in rows if row["run_id"] is not None]
    usage = [
        row["result"]["tokens"]["actual"] if row["result"] else None for row in started
    ]
    return {
        "attempts": len(started),
        "retry_attempts": len(started) if retried else 0,
        "known_tokens": sum(value for value in usage if value is not None),
        "unknown_usage": usage.count(None),
    }


def _sum_physical_executions(executions: list[dict]) -> dict[str, int]:
    return {
        field: sum(entry[field] for entry in executions)
        for field in ("attempts", "retry_attempts", "known_tokens", "unknown_usage")
    }


def _relay_cleanup_failure(row: dict, result: dict) -> bool:
    cleanup = row["cleanup"]
    return (
        row["checker_status"] in {"passed", "failed"}
        and row["files_status"] == "confirmed"
        and row["cleanup_status"] == "failed"
        and cleanup
        == {
            "error": "cleanup_unconfirmed",
            "export_drained": True,
            "server_status": "failed",
            "tunnel_closed": True,
        }
        and [(item["stage"], item["code"]) for item in row["errors"]]
        == [("cleanup", "cleanup_failed")]
        and result["execution_status"] == "success"
        and result["collection_status"] == "complete"
        and result["writers_stopped"] is True
        and result.get("proxy_closed") is True
        and result.get("harness_released") is False
        and result.get("native_continuation_safe") is True
        and result.get("continuation_ready") is False
        and result.get("observed_model") == result["model"]
        and (result["tokens"]["output"] or 0) > 0
        and [(item["stage"], item["code"]) for item in result["errors"]]
        == [("execution", "relay_shutdown_unconfirmed")]
    )


def continuation_tasks(
    report: dict, task_id: str, *, after_cleanup: bool = False
) -> list[str]:
    """Найти указанную техническую остановку и незапущенный хвост пачки."""
    if report.get("jobs", 1) > 1:
        if after_cleanup or report.get("interrupted"):
            raise CampaignError("Параллельная пачка не допускает это продолжение")
        pending = []
        failed = []
        for row in report["tasks"]:
            outcome = _outcome(row)
            if outcome == "not_started":
                pending.append(row["task_id"])
            elif outcome == "technical":
                result = row["result"]
                if (
                    result is None
                    or _run_error(result) not in {"transport_error", "provider_error"}
                    or row["errors"]
                    or row["cleanup_status"] != "success"
                    or result["collection_status"] != "complete"
                    or result["writers_stopped"] is not True
                    or result.get("proxy_closed") is not True
                    or result.get("harness_released") is not True
                ):
                    raise CampaignError("Не подтверждена безопасная остановка задачи")
                failed.append(row["task_id"])
                pending.append(row["task_id"])
        if not failed or failed[0] != task_id:
            raise CampaignError("Укажите первую техническую остановку пачки")
        return pending
    rows = report["tasks"]
    pending = []
    for row in rows:
        outcome = _outcome(row)
        if not pending and outcome in {"passed", "failed"}:
            continue
        if not pending:
            result = row["result"]
            if (
                row["task_id"] != task_id
                or outcome != "technical"
                or result is None
                or report.get("interrupted")
            ):
                raise CampaignError("Задача не соответствует технической остановке")
            if after_cleanup:
                if not _relay_cleanup_failure(row, result):
                    raise CampaignError("Задача не соответствует сбою очистки харнесса")
            elif (
                result["execution_status"] != "provider_error"
                or row["cleanup_status"] != "success"
            ):
                raise CampaignError("Задача не соответствует остановке провайдера")
        elif outcome != "not_started":
            raise CampaignError("После сбоя есть начатые задачи")
        pending.append(row["task_id"])
    if not pending:
        raise CampaignError("Технический сбой не найден")
    return pending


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
) -> bool:
    evidence = pair["model_evidence"]
    model = evidence["model_version"]
    if result["model"] != model or result.get("observed_model") not in (None, model):
        raise CampaignError(f"Другая модель у пары {pair['id']}")
    declared = pair.get("harness")
    harness = result.get("harness_provenance")
    provenance = result["provenance"]
    confirmed_codex_build = provenance["origin"] != "unavailable"
    if harness is not None:
        if (
            harness["name"] != (declared or "codex")
            or harness["commit"] != pair["harness_commit"]
        ):
            raise CampaignError(f"Другой харнесс у пары {pair['id']}")
        identity = f"{harness['name']}:{harness['commit']}"
        _check_runtime(runtime.setdefault("harnesses", {}), identity, harness)
    elif (
        declared is None
        and confirmed_codex_build
        and provenance["commit"] != pair["harness_commit"]
    ):
        # Исторический отчёт фиксировал commit Codex только в provenance.
        raise CampaignError(f"Другой commit харнесса у пары {pair['id']}")
    if confirmed_codex_build:
        _check_runtime(images, provenance["commit"], provenance)
        _check_runtime(runtime, "sandbox", {"architecture": provenance["architecture"]})
    snapshot = result["provider_snapshot"]
    _check_runtime(providers, pair["id"], snapshot)
    limits = {
        field: snapshot[field]
        for field in (
            "protocol",
            "timeout_s",
            "budget_mode",
            "budget_mechanism",
        )
    }
    limits["token_limit"] = result["tokens"]["limit"]
    auth = snapshot["auth"]
    if snapshot["budget_mode"] == "observed_usage" and auth in ("api_key", "siwc"):
        # v1 требует явный лимит ответа для API-ключа и null для SIWC.
        _check_runtime(
            runtime, f"output_limit:{auth}", {"value": snapshot["output_limit"]}
        )
    else:
        limits["output_limit"] = snapshot["output_limit"]
    _check_runtime(runtime, "model_limits", limits)
    return confirmed_codex_build and (harness is not None or declared is None)


def read_campaign(
    root: Path, manifest: dict, references: dict, continuations: tuple[dict, ...] = ()
) -> tuple[dict, dict, dict, set[str]]:
    """Проверить отчёты и найти слоты с подтверждённым ответом модели."""
    expected = slots(manifest)
    retry_limit = manifest.get("technical_retries", 0)
    if type(retry_limit) is not int or not 0 <= retry_limit <= MAX_TECHNICAL_RETRIES:
        raise CampaignError("Некорректный лимит повторов технических попыток")
    if retry_limit and (manifest["mode"] != "live" or continuations):
        raise CampaignError("Повторы доступны только в новой live-кампании")
    if set(references) - set(expected):
        raise CampaignError("Ссылка на отчёт вне плана кампании")
    by_slot = {phase["slot"]: phase for phase in continuations}
    if len(by_slot) != len(continuations):
        raise CampaignError("Повторно выбрана пачка продолжения")
    for index, phase in enumerate(continuations):
        if manifest["mode"] != "live" or phase["slot"] not in references:
            raise CampaignError("Продолжение требует исходного отчёта live-кампании")
        affected = {entry["slot"] for entry in continuations[index:]}
        for slot, recorded in phase["previous_reports"].items():
            current = references.get(slot)
            if not isinstance(current, list):
                raise CampaignError("Изменились ссылки исходной кампании")
            if slot in affected:
                current = current[: len(recorded)]
            if recorded != current:
                raise CampaignError("Изменились ссылки исходной кампании")
    attempts: dict[tuple[str, str], Attempt] = {}
    observed_response_slots: set[str] = set()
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
        if retry_limit and len(entries) > 1 + retry_limit:
            raise CampaignError(f"Число повторов превышено в {slot}")
        continuation = by_slot.get(slot)
        authorized = continuation is not None
        pending = None
        if authorized and (
            len(entries) not in {1, 2} or entries[0] != continuation["previous_report"]
        ):
            raise CampaignError("Ссылки на отчёты продолжения изменились")
        for index, reference in enumerate(entries):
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
            if report.get("jobs", 1) != manifest.get("jobs", 1):
                raise CampaignError(f"Число параллельных задач не соответствует {slot}")
            if report.get("mode") or report["provider_profile"] != pair["profile"]:
                raise CampaignError(
                    f"Отчёт качества или профиль не соответствует {slot}"
                )
            if report["batch_id"] in batches:
                raise CampaignError(f"Повторно указан исходный отчёт {slot}")
            batches.add(report["batch_id"])
            reported = [row["task_id"] for row in report["tasks"]]
            continuation_report = authorized and index == 1
            recovery_report = retry_limit and index > 0
            if recovery_report and not pending:
                raise CampaignError(f"Нет подтверждённых задач для повтора в {slot}")
            planned_tasks = (
                pending
                if continuation_report or recovery_report
                else [task["id"] for task in tasks]
            )
            if set(reported) - task_ids or (
                manifest["mode"] == "live" and reported != planned_tasks
            ):
                raise CampaignError(f"Задачи отчёта не соответствуют {slot}")
            if authorized and index == 0:
                pending = continuation_tasks(
                    report,
                    continuation["task"],
                    after_cleanup="previous_phase_sha256" in continuation,
                )
                if pending != continuation["tasks"]:
                    raise CampaignError("Набор задач продолжения изменился")
            if continuation_report:
                # Подтверждение ответа нужно и для новой пачки.
                observed_response_slots.discard(slot)
            model = report["course_model_status"]
            evidence = {k: v for k, v in model.items() if k not in {"status", "reason"}}
            if ("source" in model or manifest["mode"] == "live") and evidence != pair[
                "model_evidence"
            ]:
                raise CampaignError(f"Данные допуска модели не соответствуют {slot}")
            model_checks[pair["id"]].append(
                {
                    "report": reference["path"],
                    "status": model["status"],
                    "reason": model.get("reason"),
                    "interrupted": report.get("interrupted", False),
                    **(
                        {
                            "physical_executions": _physical_executions(
                                report["tasks"], retried=bool(recovery_report)
                            )
                        }
                        if retry_limit
                        else {}
                    ),
                }
            )
            round_rows = []
            for row in report["tasks"]:
                for field, seen in identities.items():
                    value = row[field]
                    if value is not None:
                        if value in seen:
                            raise CampaignError(f"Повторяется {field} в {slot}")
                        seen.add(value)
                result = row["result"]
                confirmed_runtime = result is not None and _observe_runtime(
                    pair, result, runtime, images, providers
                )
                runtime_evidence = (
                    result is not None
                    and confirmed_runtime
                    and (
                        "harness" not in pair
                        or result["provider_snapshot"]["auth"] in {"api_key", "siwc"}
                    )
                    and result.get("observed_model")
                    == pair["model_evidence"]["model_version"]
                )
                if (
                    runtime_evidence
                    and result["execution_status"] == "success"
                    and (result["tokens"]["output"] or 0) > 0
                ):
                    observed_response_slots.add(slot)
                outcome = _outcome(row)
                skip_reason = row["skip_reason"]
                if (
                    "harness" in pair
                    and outcome in {"passed", "failed"}
                    and not runtime_evidence
                ):
                    outcome = "technical"
                    skip_reason = "Не подтверждены харнесс, сборка среды или модель"
                measurement_error = None
                timeout = (
                    measured_timeout(row)
                    if retry_limit
                    and confirmed_runtime
                    and result["provider_snapshot"]["auth"] in {"api_key", "siwc"}
                    else None
                )
                if timeout is not None:
                    outcome = "failed"
                    measurement_error = timeout
                elif (
                    retry_limit
                    and result is not None
                    and result["execution_status"] == "timeout"
                    and outcome in {"passed", "failed"}
                ):
                    outcome = "technical"
                    skip_reason = (
                        "Не подтверждены источник таймаута или очистка попытки"
                    )
                elif (
                    retry_limit
                    and outcome == "passed"
                    and (result["execution_status"] != "success" or result["errors"])
                ):
                    outcome = "failed"
                    measurement_error = (
                        result["errors"][0]["code"]
                        if result["errors"]
                        else result["execution_status"]
                    )
                errors = row["errors"] or (
                    result["errors"] if result is not None else []
                )
                entry = {
                    "report": reference["path"],
                    "batch_id": report["batch_id"],
                    "run_id": row["run_id"],
                    "outcome": outcome,
                    "checker_status": row["checker_status"],
                    "checker_reason": row["checker_reason"],
                    "skip_reason": skip_reason,
                    "duration_s": result["duration_s"] if result is not None else None,
                    "attempt_duration_s": row["duration_s"],
                    "tokens": result["tokens"]["actual"]
                    if result is not None
                    else None,
                    "runtime_evidence": runtime_evidence,
                    "_jsonl": {
                        "timestamp": report["finished_at"],
                        "tokens_in": result["tokens"]["input"]
                        if result is not None
                        else None,
                        "tokens_out": result["tokens"]["output"]
                        if result is not None
                        else None,
                        "error": errors[0]["message"] if errors else None,
                    },
                }
                if retry_limit:
                    entry["recoverable"] = (
                        outcome == "technical" and recoverable_failure(row)
                    )
                    if measurement_error is not None:
                        entry["measurement_error"] = measurement_error
                    if timeout is not None:
                        entry["measured_timeout"] = timeout
                    round_rows.append({"task_id": row["task_id"], **entry})
                key = (slot, row["task_id"])
                if continuation_report and outcome == "not_started":
                    continue
                if recovery_report and outcome == "not_started":
                    entry = {
                        **attempts[key],
                        "recoverable": False,
                        "outcome": "technical",
                    }
                if recovery_report or (
                    continuation_report and attempts[key]["outcome"] == "technical"
                ):
                    attempts[key] = entry
                else:
                    _add_attempt(attempts, key, entry)
            if retry_limit:
                pending = (
                    None
                    if report.get("interrupted")
                    else recovery_candidates(round_rows)
                )
    if len(images) > 1 and (
        runtime.get("harnesses") or any("harness" in pair for pair in manifest["pairs"])
    ):
        raise CampaignError("Изменилась сборка Codex в образе стенда")
    attestations = {
        pair["id"]: pair["environment"]
        for pair in manifest["pairs"]
        if "environment" in pair
    }
    attested = manifest["mode"] == "live" and len(attestations) == len(
        manifest["pairs"]
    )
    model_limits = runtime.get("model_limits")
    output_limits = {profile["output_limit"] for profile in providers.values()}
    if model_limits is not None and len(output_limits) == 1:
        model_limits["output_limit"] = output_limits.pop()
    return (
        attempts,
        model_checks,
        {
            "verification": "operator_attested" if attested else "unconfirmed",
            "operator_attestations": attestations,
            "reported_architecture": runtime.get("sandbox"),
            "model_limits": model_limits,
            "codex_source_images": images,
            "reported_harnesses": runtime.get("harnesses", {}),
            "providers": providers,
            "not_reported_by_v1": [
                "deployed_service_revision",
                "deployed_harness_container_image_digest",
                "per_run_sandbox_container_image_digest",
                "per_run_mount_configuration",
                "applied_sandbox_resource_limits",
            ],
        },
        observed_response_slots,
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


def summarize(
    root: Path, manifest: dict, references: dict, continuations: tuple[dict, ...] = ()
) -> dict:
    attempts, checks, environment, observed = read_campaign(
        root, manifest, references, continuations
    )
    retry_limit = manifest.get("technical_retries", 0)
    planned = slots(manifest)
    pairs = []
    for pair in manifest["pairs"]:
        pair_id = pair["id"]
        rows = []
        for slot, (planned_pair, tasks) in planned.items():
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
                        **{
                            key: value
                            for key, value in entry.items()
                            if key != "_jsonl"
                        },
                    }
                )
        metrics = _metrics(rows)
        model_confirmed = bool(checks[pair_id]) and all(
            check["status"] == "confirmed" for check in checks[pair_id]
        )
        if retry_limit:
            measured_slots = {
                slot for slot in references if planned[slot][0]["id"] == pair_id
            }
            evidence = pair["model_evidence"]
            model_confirmed = (
                bool(measured_slots)
                and measured_slots <= observed
                and (
                    evidence["comparison"] == "exact"
                    and evidence["intelligence_index"]
                    >= evidence["baseline_intelligence_index"]
                )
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
                **(
                    {
                        "physical_executions": _sum_physical_executions(
                            [check["physical_executions"] for check in checks[pair_id]]
                        )
                    }
                    if retry_limit
                    else {}
                ),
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
    summary = {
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
    if retry_limit:
        exhausted = 0
        closed = 0
        for slot, entries in references.items():
            rows = [
                {"task_id": task["id"], **attempts[slot, task["id"]]}
                for task in planned[slot][1]
            ]
            pending = recovery_candidates(rows)
            if pending == [] and (slot in observed or attested_timeout_slot(rows)):
                closed += 1
            if pending and len(entries) > retry_limit:
                closed += 1
                exhausted += len(pending)
        summary.update(
            technical_retries=retry_limit,
            physical_executions=_sum_physical_executions(
                [pair["physical_executions"] for pair in pairs]
            ),
            schedule_complete=closed == len(planned)
            and not any(pair["interrupted"] for pair in pairs),
            measurements_complete=closed == len(planned)
            and all(
                not pair["interrupted"]
                and not any(
                    pair["metrics"][status]
                    for status in ("technical", "not_started", "missing")
                )
                for pair in pairs
            ),
            exhausted_technical_attempts=exhausted,
        )
    return summary


def export_jsonl(
    root: Path,
    manifest: dict,
    references: dict,
    continuations: tuple[dict, ...],
    destination: Path,
) -> list[Path]:
    """Export measured attempts using the course's per-pair result format."""
    attempts, _, _, _ = read_campaign(root, manifest, references, continuations)
    records: dict[str, list[dict]] = {}
    timestamps: dict[str, datetime] = {}
    for slot, (pair, tasks) in slots(manifest).items():
        pair_id, repeat, _ = slot.split("/")
        if IDENTIFIER.fullmatch(pair_id) is None or pair_id != pair["id"]:
            raise CampaignError("Некорректный ID пары для выгрузки")
        for task in tasks:
            attempt = attempts.get((slot, task["id"]))
            if attempt is None or attempt["run_id"] is None:
                continue
            data = attempt["_jsonl"]
            outcome = attempt["outcome"]
            passed = {"passed": True, "failed": False}.get(outcome)
            reason = (
                attempt.get("measurement_error") or attempt["checker_reason"]
                if passed is not None
                else attempt["skip_reason"] or data["error"] or "Технический сбой"
            )
            timestamp = datetime.fromisoformat(data["timestamp"])
            timestamps[pair_id] = max(timestamps.get(pair_id, timestamp), timestamp)
            records.setdefault(pair_id, []).append(
                {
                    "task_id": task["id"],
                    "repeat": int(repeat),
                    "pass": passed,
                    "reason": reason,
                    "tokens_in": data["tokens_in"],
                    "tokens_out": data["tokens_out"],
                    "seconds": attempt["duration_s"],
                    "outcome": outcome,
                }
            )
    paths = []
    for pair_id, rows in records.items():
        timestamp = timestamps[pair_id].astimezone(timezone.utc)
        path = destination / pair_id / f"{timestamp:%Y%m%dT%H%M%S.%fZ}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        data = b"".join(encode(row) + b"\n" for row in rows)
        with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
                try:
                    os.link(temporary, path)
                except FileExistsError:
                    if path.read_bytes() != data:
                        raise CampaignError(
                            f"Файл выгрузки уже содержит другие строки: {path}"
                        ) from None
            finally:
                temporary.unlink(missing_ok=True)
        paths.append(path)
    return paths

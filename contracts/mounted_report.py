"""Проверка формата сохранённого отчёта смонтированных попыток v1."""

import json
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource

from .validation import (
    ContractError,
    _require,
    _validate_tokens,
    provider_token_limit,
    validate_course_model_status,
)

_CHECKED = {"passed", "failed", "checker_error"}
_EVALUATED = {"passed", "failed"}


@lru_cache(maxsize=1)
def _validator() -> Draft202012Validator:
    report, *references = (
        json.loads(Path(__file__).with_name(name).read_text(encoding="utf-8"))
        for name in (
            "mounted_report.schema.json",
            "mounted.schema.json",
            "common.schema.json",
        )
    )
    Draft202012Validator.check_schema(report)
    registry = Registry().with_resources(
        (schema["$id"], Resource.from_contents(schema)) for schema in references
    )
    return Draft202012Validator(
        report, registry=registry, format_checker=FormatChecker()
    )


def _timestamp(value: str) -> datetime:
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as error:
        raise ContractError("Недопустимое время в отчёте v1") from error
    _require(moment.tzinfo is not None, "Недопустимое время в отчёте v1")
    return moment


def _check_times(record: dict[str, Any]) -> None:
    _require(
        _timestamp(record["finished_at"]) >= _timestamp(record["started_at"]),
        "Завершение предшествует началу",
    )


def _check_result(row: dict[str, Any], profile: str) -> None:
    result = row["result"]
    _require(
        all(
            result[field] == row[field] for field in ("session_id", "run_id", "task_id")
        ),
        "Итог относится к другой попытке",
    )
    _require(result["provider_profile"] == profile, "Итог содержит другой профиль")
    _check_times(result)
    _validate_tokens(result["tokens"])
    provenance = result["provenance"]
    if provenance["origin"] != "unavailable":
        _require(
            all(value is not None for value in provenance.values()),
            "Происхождение бинарника требует полной идентификации",
        )
    snapshot = result["provider_snapshot"]
    _require(
        snapshot["name"] == profile and snapshot["model"] == result["model"],
        "Снимок относится к другой конфигурации провайдера",
    )
    _require(
        result["tokens"]["limit"] == provider_token_limit(snapshot),
        "Токенный предел не соответствует снимку профиля",
    )
    if snapshot["auth"] == "siwc":
        _require(
            result["tokens"]["mode"] == snapshot["budget_mode"]
            and result["tokens"]["output_limit"] is None,
            "Расход не соответствует снимку профиля Sign in with ChatGPT",
        )
    if row["evidence_status"] == "complete":
        evidence = result["evidence"]
        _require(
            result["evidence_status"] == "complete"
            and evidence is not None
            and ("harness_provenance" not in result or "codex_version" not in evidence)
            and all(
                evidence.get(field) == result[field]
                for field in ("session_id", "run_id")
            ),
            "Доказательства не подтверждены для этой попытки",
        )


def writes_finished(row: dict[str, Any]) -> bool:
    """Можно читать дерево локальной попытки, даже если удаление ресурса не удалось."""
    result, cleanup = row["result"], row["cleanup"]
    return (
        result is not None
        and result["writers_stopped"]
        and result["collection_status"] == "complete"
        and cleanup is not None
        and cleanup["export_drained"]
        and cleanup["tunnel_closed"]
        and cleanup["server_status"] in {"success", "failed"}
    )


def _check_row(row: dict[str, Any], profile: str) -> None:
    run_id, result = row["run_id"], row["result"]
    checked = row["checker_status"] in _CHECKED
    if run_id is None:
        _require(
            all(
                row[field] is None
                for field in (
                    "session_id",
                    "result",
                    "started_at",
                    "finished_at",
                    "duration_s",
                    "trace_path",
                    "artifact_path",
                )
            )
            and all(
                row[field] == "not_run"
                for field in (
                    "files_status",
                    "cleanup_status",
                    "evidence_status",
                    "checker_status",
                )
            ),
            "Незапущенная задача содержит данные попытки",
        )
    else:
        _require(
            all(
                row[field] is not None
                for field in ("started_at", "finished_at", "duration_s")
            ),
            "В отчёте отсутствует интервал попытки",
        )
        _check_times(row)
        _require(
            row["trace_path"] in (None, f"{run_id}/trace.json")
            and row["artifact_path"] in (None, f"{run_id}/work"),
            "Ссылка относится к другой попытке",
        )
    if result is None:
        _require(
            not checked and row["skip_reason"] is not None,
            "Нет подтверждённого итога для чекера или причины пропуска",
        )
    else:
        _check_result(row, profile)
    cleanup = row["cleanup"]
    if cleanup is None:
        _require(row["cleanup_status"] == "not_run", "Исход очистки без сведений")
    else:
        confirmed = (
            cleanup["server_status"] in (None, "success")
            and cleanup["error"] is None
            and cleanup["export_drained"]
            and cleanup["tunnel_closed"]
        )
        _require(
            row["session_id"] is not None
            and row["cleanup_status"] == ("success" if confirmed else "failed"),
            "Неверный итог очистки",
        )
    if row["files_status"] == "confirmed":
        _require(
            writes_finished(row) and row["artifact_path"] is not None,
            "Рабочая папка подтверждена без барьера записи",
        )
    if checked:
        _require(
            row["files_status"] == "confirmed"
            and row["evidence_status"] in {"complete", "not_required"}
            and row["checker_reason"] is not None,
            "Проверка указана без подтверждённой рабочей папки или доказательств",
        )


def _succeeded(row: dict[str, Any]) -> bool:
    result = row["result"]
    return bool(
        result is not None
        and result["execution_status"] == "success"
        and row["files_status"] == "confirmed"
        and row["cleanup_status"] == "success"
        and row["evidence_status"] != "incomplete"
        and row["checker_status"] == "passed"
        and not row["errors"]
        and not result["errors"]
    )


def quality_totals(rows: list[dict[str, Any]]) -> dict[str, int | bool]:
    evaluated = sum(row["checker_status"] in _EVALUATED for row in rows)
    return {
        "evaluated": evaluated,
        "wrong_answers": sum(row["checker_status"] == "failed" for row in rows),
        "technical_skips": len(rows) - evaluated,
        "success": all(map(_succeeded, rows)),
    }


def smoke_totals(rows: list[dict[str, Any]]) -> dict[str, int | bool]:
    statuses = [row["smoke_status"] for row in rows]
    return {
        "evaluated": 0,
        "wrong_answers": 0,
        "technical_skips": sum(
            status in {"technical_skip", "not_run"} for status in statuses
        ),
        "success": all(status == "passed" for status in statuses),
    }


def _check_smoke(row: dict[str, Any]) -> None:
    status = row["smoke_status"]
    _require(
        row["checker_status"] == "not_run" and row["checker_reason"] is None,
        "Отчёт smoke содержит вердикт оценки качества",
    )
    _require(
        (status == "not_run") == (row["run_id"] is None),
        "Исход smoke не соответствует наличию попытки",
    )
    _require(
        (status == "passed") == (row["skip_reason"] is None),
        "Исход smoke не соответствует причине пропуска или ошибки",
    )
    if status in {"passed", "failed"}:
        _require(
            row["files_status"] == "confirmed"
            and row["cleanup_status"] == "success"
            and not row["errors"],
            "Исход smoke указан без подтверждения файлов и очистки",
        )
    if status == "passed":
        result = row["result"]
        _require(
            result is not None
            and result["execution_status"] == "success"
            and not result["errors"],
            "Успешный smoke требует корректного завершения запуска",
        )


def validate_course_model_evidence(evidence: Any) -> None:
    """Проверить структуру переданных оператором данных о рейтинге."""
    validator = _validator()
    facts = validator.schema["$defs"]["course_model_evidence"]
    _require(
        validator.evolve(schema=facts).is_valid(evidence),
        "Нужны версия модели, индекс, дата, тип сравнения и два источника рейтинга",
    )
    _timestamp(evidence["checked_at"])
    try:
        json.dumps(evidence, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except ValueError as error:
        raise ContractError("Некорректные данные о рейтинге") from error


def course_model_status(
    rows: list[dict[str, Any]], evidence: dict[str, Any] | None
) -> dict[str, Any]:
    if evidence is None:
        return {
            "status": "unconfirmed",
            "model_version": None,
            "intelligence_index": None,
            "checked_at": None,
            "reason": "Версия модели, рейтинг и дата проверки допуска не подтверждены",
        }
    results = [row["result"] for row in rows if row["result"] is not None]
    models = {result["model"] for result in results}
    observed_models = {
        result["observed_model"] for result in results if "observed_model" in result
    }
    model_errors = {error["code"] for result in results for error in result["errors"]}
    if (
        len(models) > 1
        or len(observed_models) > 1
        or "model_version_changed" in model_errors
    ):
        reason = "В наборе использованы разные версии модели"
    elif "invalid_provider_model" in model_errors:
        reason = "Провайдер вернул некорректный идентификатор модели"
    elif evidence["intelligence_index"] < evidence["baseline_intelligence_index"]:
        reason = "Индекс указанной модели ниже порога сравнения на дату проверки"
    elif observed_models and observed_models != {evidence["model_version"]}:
        reason = "Версия модели из рейтинга не совпадает с моделью прогона"
    elif evidence["comparison"] == "model_upper_bound":
        reason = "Известна только верхняя граница индекса модели"
    elif not any(
        result["provider_snapshot"]["auth"] in {"api_key", "siwc"}
        and result["execution_status"] == "success"
        and (result["tokens"]["output"] or 0) > 0
        and result.get("observed_model") == evidence["model_version"]
        for result in results
    ):
        reason = "Нет успешной попытки API с подтверждённой версией модели из рейтинга"
    else:
        reason = None
    return {
        **evidence,
        "status": "unconfirmed" if reason else "confirmed",
        "reason": reason,
    }


def validate_mounted_report(report: Any) -> None:
    """Проверить JSON и согласованность попыток с итоговыми счётчиками."""
    try:
        json.dumps(report, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as error:
        raise ContractError("Ожидался корректный отчёт JSON v1") from error
    error = next(_validator().iter_errors(report), None)
    if error is not None:
        raise ContractError(f"Нарушение схемы отчёта v1 ({error.validator})")
    _check_times(report)
    rows = report["tasks"]
    _require(
        len({row["task_id"] for row in rows}) == len(rows),
        "Повторяющиеся задачи в отчёте",
    )
    for field in ("session_id", "run_id"):
        values = [row[field] for row in rows if row[field] is not None]
        _require(
            len(set(values)) == len(values), "Повторяющиеся идентификаторы попыток"
        )
    cleanup_failed = False
    smoke = report.get("mode") == "smoke"
    parallel = "jobs" in report
    stopped_after = report.get("stopped_after")
    if stopped_after is not None:
        _require(stopped_after <= len(rows), "Остановка указана вне набора задач")
    for index, row in enumerate(rows):
        if not parallel:
            _require(
                not cleanup_failed or row["run_id"] is None,
                "Новая попытка запущена после ошибки очистки",
            )
        elif stopped_after is not None and index >= stopped_after:
            _require(row["run_id"] is None, "Новая попытка запущена после остановки")
        _check_row(row, report["provider_profile"])
        if smoke:
            _check_smoke(row)
        cleanup_failed |= row["cleanup_status"] == "failed"
    totals = smoke_totals(rows) if smoke else quality_totals(rows)
    if parallel and (
        cleanup_failed or totals["technical_skips"] or report.get("interrupted")
    ):
        _require(stopped_after is not None, "Не указана граница остановки пачки")
    if parallel:
        started = sum(row["run_id"] is not None for row in rows)
        _require(
            all(
                (row["run_id"] is not None) == (index < started)
                for index, row in enumerate(rows)
            ),
            "Запуски не образуют начальный отрезок пачки",
        )
        if stopped_after is not None:
            _require(
                stopped_after == started
                or (stopped_after == started + 1 and bool(rows[started]["errors"])),
                "Граница остановки не совпадает с допуском задач",
            )
    if report.get("interrupted"):
        totals["success"] = False
    for field, expected in totals.items():
        _require(report[field] == expected, f"Неверное значение поля отчёта {field}")
    model = report["course_model_status"]
    if model["checked_at"] is not None:
        _timestamp(model["checked_at"])
    validate_course_model_status(model)
    if "source" in model:
        _require(not smoke, "Допуск модели относится к прогону качества")
        evidence = {
            key: value
            for key, value in model.items()
            if key not in {"reason", "status"}
        }
        _require(
            course_model_status(rows, evidence)["status"] == model["status"],
            "Статус допуска модели расходится с результатами набора",
        )
        _require(
            model["status"] != "confirmed" or model["reason"] is None,
            "Подтверждённый допуск содержит причину отказа",
        )

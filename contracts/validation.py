"""Проверки общих определений контрактов."""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

DEFAULT_TOKEN_LIMIT = 30_000


class ContractError(ValueError):
    """Сообщение не соответствует контракту; текст не раскрывает его содержимое."""


@lru_cache(maxsize=1)
def _common_schema() -> dict[str, Any]:
    document = json.loads(
        Path(__file__).with_name("common.schema.json").read_text(encoding="utf-8")
    )
    Draft202012Validator.check_schema(document)
    return document


@lru_cache(maxsize=8)
def _validator(kind: str) -> Draft202012Validator:
    document = {**_common_schema(), "$ref": f"#/$defs/{kind}"}
    return Draft202012Validator(document, format_checker=FormatChecker())


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _validate(kind: str, payload: Any) -> None:
    """Проверить JSON-схему и семантику, не изменяя исходное сообщение."""
    try:
        encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False)
        encoded.encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ContractError("Ожидалось корректное UTF-8 JSON-сообщение") from exc
    _require(len(encoded) <= 2_500_000, "Сообщение превышает предел размера")
    error = next(_validator(kind).iter_errors(payload), None)
    if error is not None:
        # ValidationError.message может содержать секрет из отклонённого поля.
        raise ContractError(f"Нарушено ограничение схемы: {error.validator}")


def is_storage_id(value: object) -> bool:
    return _validator("storage_id").is_valid(value)


def validate_storage_id(value: object) -> None:
    _validate("storage_id", value)


def validate_fingerprint(value: object) -> None:
    _validate("fingerprint", value)


def validate_task_id(value: object) -> None:
    _validate("task_id", value)


def validate_provenance(value: object) -> None:
    _validate("provenance", value)


def validate_harness_provenance(value: object) -> None:
    _validate("harness_provenance", value)


def validate_provider_snapshot(snapshot: Any, profile: str) -> None:
    """Проверить полный снимок профиля нового запуска."""
    _validate("provider_snapshot", snapshot)
    _require(
        snapshot["name"] == profile
        and (snapshot["auth"] != "api_key" or snapshot["api_key_env"] is not None),
        "Неполный или чужой снимок профиля",
    )


def provider_token_limit(snapshot: dict[str, Any]) -> int:
    """Вернуть токенный предел из проверенного снимка профиля."""
    return snapshot.get("token_limit", DEFAULT_TOKEN_LIMIT)


def _validate_tokens(tokens: dict[str, Any]) -> None:
    actual = tokens["actual"]
    _require(
        (actual is None) == (tokens["unknown_reason"] is not None),
        "Неизвестный расход требует причины; известный её исключает",
    )
    mode = tokens["mode"]
    output_limit = tokens["output_limit"]
    if output_limit is None:
        _require(
            mode == "observed_usage" and tokens["reserved"] == 0,
            "Без ограничения выхода нет отдельного резерва выходных токенов",
        )
    elif mode == "strict":
        known = (
            actual
            if actual is not None
            else (tokens["input"] or 0) + (tokens["output"] or 0)
        )
        _require(
            known + tokens["reserved"] <= tokens["limit"],
            "Расход и удержанный резерв превышают токенный предел",
        )
    else:
        _require(
            tokens["reserved"] <= output_limit,
            "Наблюдаемый режим резервирует только выход одного запроса",
        )
    _require(
        tokens["over_target"] == (None if actual is None else actual > tokens["limit"]),
        "Неверная отметка превышения целевого расхода",
    )
    if actual is not None:
        _require(
            tokens["input"] is not None and tokens["output"] is not None,
            "Известный расход требует входные и выходные токены",
        )
        _require(tokens["input"] + tokens["output"] == actual, "Неверная сумма токенов")
    if tokens["input"] is not None and tokens["cached"] is not None:
        _require(tokens["cached"] <= tokens["input"], "Кэш превышает входные токены")


def validate_course_model_status(model: dict[str, Any]) -> None:
    """Подтверждённый допуск требует версии, индекса и даты проверки."""
    if model["status"] == "confirmed":
        _require(
            all(
                model[key] is not None
                for key in ("model_version", "intelligence_index", "checked_at")
            ),
            "Допуск модели не подтверждён данными",
        )
    else:
        _require(model["reason"] is not None, "Неподтверждённый допуск требует причины")

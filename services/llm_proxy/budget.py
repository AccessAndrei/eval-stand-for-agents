"""Строгий резерв mock и остановка API-провайдера между запросами."""

from __future__ import annotations

import json
import logging
import re
import secrets
from dataclasses import dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

from contracts.validation import provider_token_limit, validate_provider_snapshot
from services.common.storage import atomic_json

LOGGER = logging.getLogger(__name__)
MAX_REQUEST_TRACE_ENTRIES = 128


class BudgetError(RuntimeError):
    """Превышение бюджета либо неопределённый расход."""


@dataclass(frozen=True)
class RunBinding:
    """Идентичность запуска в сессии, сохранённая до выдачи полномочия."""

    session_id: str
    run_id: str

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value)
            for value in (self.session_id, self.run_id)
        ):
            raise ValueError("invalid_run_binding")

    @classmethod
    def read(cls, value: object) -> RunBinding:
        if (
            not isinstance(value, dict)
            or value.keys() != {"version", "session_id", "run_id"}
            or value["version"] != "v1"
        ):
            raise ValueError("invalid_run_binding")
        return cls(value["session_id"], value["run_id"])

    def public(self) -> dict[str, str]:
        return {"version": "v1", "session_id": self.session_id, "run_id": self.run_id}


@dataclass(slots=True)
class Ledger:
    """Один последовательный владелец; незавершённый резерв не освобождается."""

    path: Path
    binding: RunBinding
    data: dict[str, Any]
    _active_grant: str | None = field(default=None, repr=False)

    @classmethod
    def create(
        cls,
        path: Path,
        profile_snapshot: dict[str, Any],
        binding: RunBinding,
    ) -> Ledger:
        if path.exists():
            raise ValueError("run_conflict")
        profile = profile_snapshot["name"]
        validate_provider_snapshot(profile_snapshot, profile)
        grant = secrets.token_urlsafe(32)
        ledger = cls(
            path,
            binding,
            {
                "profile": profile,
                "mode": profile_snapshot["budget_mode"],
                "output_limit": profile_snapshot["output_limit"],
                "input": 0,
                "output": 0,
                "cached": 0,
                "reservations": {},
                "closed": False,
                "error": None,
                "requests": 0,
                "profile_snapshot": profile_snapshot.copy(),
                "binding": binding.public(),
                "token_sha256": sha256(grant.encode()).hexdigest(),
            },
            grant,
        )
        ledger.save()
        return ledger

    @classmethod
    def load(cls, path: Path) -> Ledger:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("invalid_run_ledger")
        binding = RunBinding.read(data.get("binding"))
        snapshot = data["profile_snapshot"]
        validate_provider_snapshot(snapshot, data["profile"])
        if (
            "token" in data
            or not isinstance(digest := data.get("token_sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", digest)
        ):
            raise ValueError("invalid_run_grant_verifier")
        if (data["mode"], data["output_limit"]) != (
            snapshot["budget_mode"],
            snapshot["output_limit"],
        ):
            raise ValueError("invalid_run_budget")
        return cls(path, binding, data)

    @property
    def inference_token(self) -> str | None:
        return self._active_grant

    def matches_grant(self, authorization: str) -> bool:
        scheme, _, grant = authorization.partition(" ")
        if scheme != "Bearer" or not grant:
            return False
        try:
            proof = sha256(grant.encode()).hexdigest()
        except UnicodeError:
            return False
        return secrets.compare_digest(self.data["token_sha256"], proof)

    def save(self) -> None:
        atomic_json(self.path, self.data)
        self.path.chmod(0o600)

    def reserve(self, input_bound: int, output_bound: int) -> str:
        if self.data["mode"] != "strict":
            raise ValueError("observed_usage_requires_reserve_observed")
        if type(input_bound) is not int or input_bound < 0:
            raise ValueError("invalid_input_bound")
        self._check_output(output_bound)
        self.check_open()
        held = self._held()
        spent = self.data["input"] + self.data["output"]
        if input_bound + output_bound + held + spent > self._token_limit:
            self.fail("budget_exceeded")
            raise BudgetError("budget_exceeded")
        return self._reserve(input_bound, output_bound)

    def check_open(self) -> None:
        """Отклонить завершённую попытку до любых внешних действий."""
        if self.data["closed"] or self.data["error"]:
            raise BudgetError(self.data["error"] or "run_closed")

    def _check_output(self, bound: int | None) -> None:
        limit = self.data["output_limit"]
        if limit is None:
            valid = bound is None
        else:
            valid = type(bound) is int and 1 <= bound <= limit
        if not valid:
            raise ValueError("invalid_output_bound")

    def reserve_observed(self, output_bound: int | None = None) -> str:
        """Разрешить следующий запрос по уже известному usage, не оценивать вход.

        None в резерве означает отсутствие верхней границы.
        Последний запрос может превысить цель; следующий не уйдёт.
        """
        if self.data["mode"] != "observed_usage":
            raise ValueError("strict_budget_requires_input_bound")
        self.check_open()
        output_bound = (
            self.data["output_limit"] if output_bound is None else output_bound
        )
        self._check_output(output_bound)
        if self.data["reservations"]:
            self.fail("upstream_usage_unconfirmed")
            raise BudgetError("upstream_usage_unconfirmed")
        if self.data["input"] + self.data["output"] >= self._token_limit:
            self.fail("budget_exceeded")
            raise BudgetError("budget_exceeded")
        return self._reserve(None, output_bound)

    def _reserve(self, input_bound: int | None, output_bound: int | None) -> str:
        request_id = secrets.token_hex(12)
        self.data["reservations"][request_id] = [input_bound, output_bound]
        self.data["requests"] += 1
        self.save()
        return request_id

    def settle(self, request_id: str, usage: dict[str, Any]) -> dict[str, int]:
        incoming, outgoing = usage.get("input_tokens"), usage.get("output_tokens")
        details = usage.get("input_tokens_details") or {}
        if not isinstance(details, dict):
            self.fail("provider_budget_violation")
            raise BudgetError("provider_budget_violation")
        cached = details.get("cached_tokens", 0)
        bounds = self.data["reservations"][request_id]
        if (
            any(type(x) is not int or x < 0 for x in (incoming, outgoing, cached))
            or cached > incoming
        ):
            self.fail("provider_budget_violation")
            raise BudgetError("provider_budget_violation")
        violation = bounds[1] is not None and outgoing > bounds[1]
        if self.data["mode"] == "strict" and (incoming > bounds[0] or violation):
            self.fail("provider_budget_violation")
            raise BudgetError("provider_budget_violation")
        self.data["input"] += incoming
        self.data["output"] += outgoing
        self.data["cached"] += cached
        del self.data["reservations"][request_id]
        self.save()
        if violation:
            # Известный расход сохраняется даже при нарушенном провайдером cap.
            self.fail("provider_budget_violation")
            raise BudgetError("provider_budget_violation")
        return {
            "input": incoming,
            "output": outgoing,
            "cached": cached,
            "actual": incoming + outgoing,
        }

    def record_request_trace(
        self,
        *,
        number: int,
        started_at: datetime,
        duration_s: float,
        outcome: str,
        tokens: dict[str, int] | None,
    ) -> None:
        entries = self.data.setdefault("request_trace", [])
        if len(entries) >= MAX_REQUEST_TRACE_ENTRIES:
            return
        entries.append(
            {
                "request_number": number,
                "started_at": started_at.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "duration_s": round(duration_s, 6),
                "outcome": outcome,
                "tokens": tokens,
            }
        )
        try:
            self.save()
        except OSError:
            LOGGER.warning("Запись метаданных запроса к модели недоступна")

    def fail(self, code: str) -> None:
        self.data["error"] = self.data["error"] or code
        self._active_grant = None
        self.save()

    def observe_model(self, model: object) -> None:
        """Сохранить идентификатор upstream без текста ответа."""
        if model is None:
            return
        if not isinstance(model, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}", model
        ):
            self.fail("invalid_provider_model")
            raise BudgetError("invalid_provider_model")
        previous = self.data.get("observed_model")
        if previous is None:
            self.data["observed_model"] = model
            self.save()
        elif previous != model:
            self.fail("model_version_changed")
            raise BudgetError("model_version_changed")

    def close(self) -> None:
        self.data["closed"] = True
        self._active_grant = None
        self.save()

    def tokens(self) -> dict[str, Any]:
        held = self._held()
        unknown = bool(self.data["reservations"])
        actual = None if unknown else self.data["input"] + self.data["output"]
        limit = self._token_limit
        return {
            "limit": limit,
            "mode": self.data["mode"],
            "output_limit": self.data["output_limit"],
            "over_target": None if actual is None else actual > limit,
            "actual": actual,
            "input": self.data["input"],
            "output": self.data["output"],
            "cached": self.data["cached"],
            "reserved": held,
            "unknown_reason": "upstream_usage_unconfirmed" if unknown else None,
        }

    @property
    def _token_limit(self) -> int:
        return provider_token_limit(self.data["profile_snapshot"])

    def _held(self) -> int:
        # В observed_usage это лишь pending output cap, не общий резерв токенов.
        return sum(
            sum(bound or 0 for bound in bounds)
            for bounds in self.data["reservations"].values()
        )


def run_path(state_dir: Path, run_id: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", run_id):
        raise ValueError("invalid_run_id")
    return state_dir / f"{run_id}.json"

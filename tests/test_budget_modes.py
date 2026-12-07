"""Разница строгого mock-предела и observed_usage у API-провайдера."""

from dataclasses import replace
from pathlib import Path

import pytest

from contracts.validation import ContractError, validate_provider_snapshot
from services.gateway.runtime import Runtime
from services.llm_proxy.budget import BudgetError, Ledger, RunBinding
from services.llm_proxy.profiles import ProfileError, load_profiles


def observed(tmp_path: Path) -> Ledger:
    profile = load_profiles(
        Path("config/profiles.json"),
        {"MODEL_ID": "custom-model", "MODEL_ENDPOINT": "https://provider.example/v1"},
    )["api"]
    return Ledger.create(
        tmp_path / "api.json", profile.snapshot(), RunBinding("a" * 32, "b" * 32)
    )


def test_last_observed_request_may_overshoot_without_changing_execution(
    tmp_path: Path,
) -> None:
    ledger = observed(tmp_path)
    first = ledger.reserve_observed()
    ledger.settle(first, {"input_tokens": 29_000, "output_tokens": 500})
    last = ledger.reserve_observed(2048)
    assert ledger.data["reservations"][last] == [None, 2048]
    ledger.settle(last, {"input_tokens": 2_000, "output_tokens": 200})
    assert ledger.tokens() == {
        "mode": "observed_usage",
        "limit": 30_000,
        "output_limit": 2048,
        "actual": 31_700,
        "over_target": True,
        "input": 31_000,
        "output": 700,
        "cached": 0,
        "reserved": 0,
        "unknown_reason": None,
    }
    assert ledger.data["error"] is None
    with pytest.raises(BudgetError, match="budget_exceeded"):
        ledger.reserve_observed()
    assert ledger.data["requests"] == 2
    assert ledger.tokens()["actual"] == 31_700


def test_exact_observed_target_stops_next_request(tmp_path: Path) -> None:
    ledger = observed(tmp_path)
    request = ledger.reserve_observed()
    ledger.settle(request, {"input_tokens": 29_000, "output_tokens": 1000})
    assert ledger.tokens()["over_target"] is False
    with pytest.raises(BudgetError, match="budget_exceeded"):
        ledger.reserve_observed()


def test_natural_completion_above_target_does_not_invent_budget_error(
    tmp_path: Path,
) -> None:
    ledger = observed(tmp_path)
    request = ledger.reserve_observed()
    ledger.settle(request, {"input_tokens": 40_000, "output_tokens": 100})
    ledger.close()
    assert ledger.data["error"] is None
    assert ledger.tokens()["actual"] == 40_100
    assert ledger.tokens()["over_target"] is True


def test_unknown_observed_usage_blocks_after_restart_without_fake_input_bound(
    tmp_path: Path,
) -> None:
    ledger = observed(tmp_path)
    settled = ledger.reserve_observed()
    ledger.settle(settled, {"input_tokens": 100, "output_tokens": 10})
    pending = ledger.reserve_observed()
    restarted = Ledger.load(tmp_path / "api.json")
    assert restarted.data["reservations"][pending] == [None, 2048]
    tokens = restarted.tokens()
    assert tokens["actual"] is None
    assert tokens["over_target"] is None
    assert tokens["reserved"] == 2048  # Только выход, не оценка полного входа.
    assert tokens["input"] == 100 and tokens["output"] == 10
    assert tokens["unknown_reason"] == "upstream_usage_unconfirmed"
    with pytest.raises(BudgetError, match="upstream_usage_unconfirmed"):
        restarted.reserve_observed()
    assert restarted.data["requests"] == 2


def test_hard_output_cap_is_still_enforced_and_actual_violation_not_hidden(
    tmp_path: Path,
) -> None:
    ledger = observed(tmp_path)
    with pytest.raises(ValueError, match="output_bound"):
        ledger.reserve_observed(2049)
    request = ledger.reserve_observed(10)
    with pytest.raises(BudgetError, match="provider_budget_violation"):
        ledger.settle(request, {"input_tokens": 50, "output_tokens": 11})
    assert ledger.tokens()["actual"] == 61
    assert ledger.tokens()["reserved"] == 0
    with pytest.raises(BudgetError, match="provider_budget_violation"):
        ledger.reserve_observed()


def test_invalid_usage_does_not_release_unknown_observed_request(
    tmp_path: Path,
) -> None:
    ledger = observed(tmp_path)
    request = ledger.reserve_observed()
    with pytest.raises(BudgetError, match="provider_budget_violation"):
        ledger.settle(request, {"input_tokens": True, "output_tokens": 10})
    assert ledger.tokens()["actual"] is None
    assert request in ledger.data["reservations"]


def test_modes_cannot_silently_use_each_others_reservations(tmp_path: Path) -> None:
    profile = load_profiles(Path("config/profiles.json"))["mock"]
    snapshot = profile.snapshot()
    assert "token_limit" not in snapshot
    with pytest.raises(ProfileError, match="invalid_token_limit"):
        replace(profile, token_limit=50_000).compatible()
    with pytest.raises(ContractError):
        validate_provider_snapshot({**snapshot, "token_limit": 50_000}, "mock")
    strict = Ledger.create(
        tmp_path / "mock.json", profile.snapshot(), RunBinding("a" * 32, "c" * 32)
    )
    with pytest.raises(ValueError, match="strict_budget_requires_input_bound"):
        strict.reserve_observed()
    live = observed(tmp_path)
    with pytest.raises(ValueError, match="observed_usage_requires_reserve_observed"):
        live.reserve(100, 2048)


def test_profile_snapshot_retains_mode_and_output_limit_after_reload(
    tmp_path: Path,
) -> None:
    profile = load_profiles(
        Path("config/profiles.json"),
        {"MODEL_ID": "custom-model", "MODEL_ENDPOINT": "https://provider.example/v1"},
    )["api"]
    snapshot = profile.snapshot()
    ledger = Ledger.create(
        tmp_path / "api.json", snapshot, RunBinding("a" * 32, "b" * 32)
    )
    snapshot["budget_mode"] = "strict"
    snapshot["output_limit"] = 1
    restarted = Ledger.load(tmp_path / "api.json")
    assert restarted.data["profile_snapshot"] == ledger.data["profile_snapshot"]
    assert restarted.tokens()["mode"] == "observed_usage"
    assert restarted.tokens()["output_limit"] == 2048


def test_api_profile_accepts_arbitrary_model_endpoint_and_output_limit() -> None:
    profile = load_profiles(
        Path("config/profiles.json"),
        {"MODEL_ID": "custom-model", "MODEL_ENDPOINT": "https://provider.example/v1"},
    )["api"]
    profile.compatible()
    for change in (
        {"model": "different"},
        {"endpoint": "https://other.example/v2"},
        {"output_limit": 8192},
    ):
        replace(profile, **change).compatible()
    for change in ({"auth": "chatgpt"}, {"budget_mode": "strict"}):
        with pytest.raises(ProfileError):
            replace(profile, **change).compatible()


def test_siwc_unbounded_request_blocks_replay_and_reports_unknown_usage(
    tmp_path: Path,
) -> None:
    profile = load_profiles(Path("config/profiles.json"), {"MODEL_ID": "gpt-6-luna"})[
        "chatgpt_plan"
    ]
    profile.compatible()
    with pytest.raises(ProfileError, match="invalid_siwc_profile"):
        replace(profile, endpoint="https://unrelated.example/v1").compatible()

    binding = RunBinding("a" * 32, "b" * 32)
    ledger = Ledger.create(tmp_path / "siwc.json", profile.snapshot(), binding)
    pending = ledger.reserve_observed()
    assert ledger.data["reservations"][pending] == [None, None]
    restarted = Ledger.load(ledger.path)
    unknown = restarted.tokens()
    assert unknown["limit"] == 50_000
    assert unknown["reserved"] == 0
    assert unknown["actual"] is None
    gateway = Runtime.unknown_tokens(profile.snapshot(), "token_accounting_unavailable")
    assert gateway["limit"] == unknown["limit"]
    assert gateway["output_limit"] is None
    assert gateway["reserved"] == 0
    with pytest.raises(BudgetError, match="upstream_usage_unconfirmed"):
        restarted.reserve_observed()


@pytest.mark.parametrize("final_total", [50_000, 50_500])
def test_siwc_stops_next_request_at_configured_target(
    tmp_path: Path, final_total: int
) -> None:
    profile = load_profiles(Path("config/profiles.json"), {"MODEL_ID": "gpt-6-luna"})[
        "chatgpt_plan"
    ]
    snapshot = profile.snapshot()
    assert snapshot["token_limit"] == 50_000
    ledger = Ledger.create(
        tmp_path / "siwc.json", snapshot, RunBinding("a" * 32, "b" * 32)
    )
    pending = ledger.reserve_observed()
    ledger.settle(pending, {"input_tokens": 27_000, "output_tokens": 3500})
    assert ledger.tokens()["actual"] == 30_500
    assert ledger.tokens()["over_target"] is False

    pending = ledger.reserve_observed()
    ledger.settle(pending, {"input_tokens": final_total - 31_000, "output_tokens": 500})
    assert ledger.tokens()["actual"] == final_total
    assert ledger.tokens()["over_target"] is (final_total > 50_000)
    assert ledger.data["error"] is None
    with pytest.raises(BudgetError, match="budget_exceeded"):
        ledger.reserve_observed()
    assert ledger.data["requests"] == 2

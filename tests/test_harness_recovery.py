"""Сверка на синтетическом /proc: настоящим процессам сигналы не посылаются."""

import asyncio
import json
import os
import shutil
import signal
import time
from pathlib import Path

import pytest

from services.harness.recovery import (
    OWNER_ENV,
    HarnessRecovery,
    ProcessIdentity,
    RecoveryError,
)
from services.harness.settings import COMMIT, VERSION

RecoveryFixture = tuple[HarnessRecovery, Path, list[tuple[int, int]]]

SESSION = "a" * 32
FINGERPRINT = "b" * 64

PROGRAMS = {
    "/trusted/codex": ("app-server", "--listen", "stdio://"),
    "/trusted/python": ("-m", "services.harness.relay"),
}


def configured_home(state: Path, run_id: str) -> Path:
    home = state / run_id
    home.mkdir(mode=0o700)
    for name in ("config.toml", "environments.toml"):
        path = home / name
        path.write_text("token = 'never-store-this-config-secret'\n")
        path.chmod(0o600)
    return home


def register_turn(owner: HarnessRecovery) -> tuple[Path, str]:
    home, nonce = owner.begin_attempt("run-1", SESSION, FINGERPRINT)
    configured_home(home.parent, SESSION)
    return home, nonce


def process(
    proc: Path,
    pid: int,
    sid: int,
    home: Path,
    nonce: str,
    *,
    program: str = "/trusted/codex",
    started: int = 11,
    arguments: tuple[str, ...] | None = None,
    uid: int | None = None,
) -> None:
    directory = proc / str(pid)
    directory.mkdir()
    fields = ["S", "0", str(pid), str(sid), *(["0"] * 15), str(started)]
    (directory / "stat").write_text(f"{pid} (fake process) " + " ".join(fields))
    process_uid = os.getuid() if uid is None else uid
    (directory / "status").write_text(
        "Uid:\t" + "\t".join([str(process_uid)] * 4) + "\n"
    )
    (directory / "exe").symlink_to(program)
    argv = (
        program,
        *(PROGRAMS.get(program, ("other",)) if arguments is None else arguments),
    )
    (directory / "cmdline").write_bytes(
        b"\0".join(os.fsencode(arg) for arg in argv) + b"\0"
    )
    (directory / "environ").write_bytes(
        b"MANAGER_TOKEN=never-store-this-environment-secret\0"
        + b"CODEX_HOME="
        + os.fsencode(home)
        + b"\0"
        + OWNER_ENV.encode()
        + b"="
        + nonce.encode()
        + b"\0"
    )


@pytest.fixture
def recovery(tmp_path: Path) -> tuple[HarnessRecovery, Path, list[tuple[int, int]]]:
    proc = tmp_path / "proc"
    proc.mkdir()
    signals = []

    def stop(identity: ProcessIdentity, number: int) -> None:
        signals.append((identity.pid, number))
        shutil.rmtree(proc / str(identity.pid))

    owner = HarnessRecovery(
        tmp_path / "state",
        mounted_state=tmp_path / "mounted",
        proc_root=proc,
        allowed_programs=PROGRAMS,
        send_signal=stop,
        per_attempt_s=0.2,
        startup_s=0.5,
    )
    return owner, proc, signals


def test_registry_precedes_spawn_and_unknown_is_not_released(
    recovery: RecoveryFixture,
) -> None:
    owner, _, _ = recovery
    _, nonce = register_turn(owner)
    assert len(nonce) == 64
    assert owner.status("unknown") is None
    assert owner.status("run-1")["released"] is False
    assert owner.status("run-1")["done"] is False
    with pytest.raises(RecoveryError, match="attempt_already_registered"):
        owner.begin_attempt("run-1", SESSION, FINGERPRINT)
    with pytest.raises(RecoveryError, match="invalid_run_id"):
        owner.status("../foreign")


def test_no_processes_after_container_restart_proves_cleanup(
    recovery: RecoveryFixture,
) -> None:
    owner, _, signals = recovery
    home, _ = register_turn(owner)
    controls = asyncio.run(owner.reconcile())
    assert controls == {"run-1": {"released": True, "session_id": SESSION}}
    result = owner.status("run-1")
    assert result["done"] and result["released"]
    assert result["execution_status"] == "interrupted"
    assert result["evidence_complete"] is False
    assert home.is_dir() and not (home / "environments.toml").exists()
    assert signals == []
    assert asyncio.run(owner.reconcile()) == controls
    assert owner.status("run-1") == result
    saved = (owner.receipts / "run-1.json").read_text()
    assert "never-store-this" not in saved


def test_app_server_relay_and_owned_session_descendants_are_stopped(
    recovery: RecoveryFixture,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce)
    process(proc, 500002, 500001, home, nonce, program="/trusted/python")
    process(proc, 500003, 500001, home, nonce, program="/other/owned-child")
    process(proc, 500010, 500010, owner.state / "foreign", "other")
    result = asyncio.run(owner.reconcile())["run-1"]
    assert result["released"]
    assert {pid for pid, _ in signals} == {500001, 500002, 500003}
    assert (proc / "500010").exists()


def test_orphan_relay_with_separate_group_is_still_owned(
    recovery: RecoveryFixture,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500002, 500001, home, nonce, program="/trusted/python")
    assert asyncio.run(owner.reconcile())["run-1"]["released"]
    assert signals == [(500002, signal.SIGTERM)]


@pytest.mark.parametrize(
    "kind",
    ["wrong_nonce", "unknown_program", "mixed_session", "wrong_session", "wrong_argv"],
)
def test_unconfirmed_ownership_preserves_processes_and_home(
    recovery: RecoveryFixture, kind: str
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(
        proc,
        500001,
        500002 if kind == "wrong_session" else 500001,
        home,
        "different" if kind == "wrong_nonce" else nonce,
        program="/other/foreign" if kind == "unknown_program" else "/trusted/codex",
        arguments=("exec",) if kind == "wrong_argv" else None,
    )
    if kind == "mixed_session":
        process(
            proc,
            500002,
            500001,
            owner.state / "foreign",
            "different",
            program="/other/foreign",
        )
    controls = asyncio.run(owner.reconcile())["run-1"]
    assert controls == {"released": False, "session_id": SESSION}
    assert owner.status("run-1")["cleanup_error"] == "harness_cleanup_unconfirmed"
    assert home.exists()
    assert signals == []
    assert (proc / "500001").exists()


def test_pid_reuse_between_scan_and_signal_never_signals_new_process(
    recovery: RecoveryFixture,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce)
    before = owner._process(500001, home, nonce)
    shutil.rmtree(proc / "500001")
    process(proc, 500001, 500001, owner.state / "foreign", "other", started=12)
    owner._signal(before, signal.SIGKILL, home, nonce)
    assert signals == []
    assert (proc / "500001").exists()


def test_ignored_first_signal_escalates_within_deadline(
    recovery: RecoveryFixture,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce)

    def ignore_term(identity: ProcessIdentity, number: int) -> None:
        signals.append((identity.pid, number))
        if number == signal.SIGKILL:
            shutil.rmtree(proc / str(identity.pid))

    owner.send_signal = ignore_term
    assert asyncio.run(owner.reconcile())["run-1"]["released"]
    assert signal.SIGTERM in [number for _, number in signals]
    assert signal.SIGKILL in [number for _, number in signals]


def test_unstoppable_process_blocks_next_run_boundedly(
    recovery: RecoveryFixture,
) -> None:
    owner, proc, _ = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce)
    owner.send_signal = lambda identity, number: None
    started = time.monotonic()
    result = asyncio.run(owner.reconcile())["run-1"]
    assert time.monotonic() - started < 0.5
    assert result["released"] is False
    assert home.exists()


def native_snapshot() -> dict:
    return {
        "execution_status": "success",
        "released": True,
        "thread_id": "thread-1",
        "turn_id": "turn-1",
        "events": [{"item_id": "item-1"}],
        "evidence_complete": True,
        "harness_provenance": {"name": "codex", "version": VERSION, "commit": COMMIT},
    }


def test_normal_completion_receipt_preserves_native_evidence(
    recovery: RecoveryFixture,
) -> None:
    owner, _, _ = recovery
    home, _ = register_turn(owner)
    result = asyncio.run(owner.complete("run-1", native_snapshot()))
    assert result["released"] and result["done"]
    assert result["execution_status"] == "success"
    assert result["evidence_complete"] is True
    assert result["events"] == native_snapshot()["events"]
    assert result["harness_provenance"] == native_snapshot()["harness_provenance"]
    assert home.is_dir() and not (home / "environments.toml").exists()
    asyncio.run(owner.reconcile())
    assert owner.status("run-1") == result


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("traces", [{"output": "old trace"}]),
        ("trace_truncated", True),
        ("codex_version", VERSION),
        ("legacy_home", "/old/session-home"),
    ],
)
def test_legacy_receipt_fields_are_rejected_without_cleanup(
    recovery: RecoveryFixture,
    field: str,
    value: object,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    receipt = owner.receipts / "run-1.json"
    record = json.loads(receipt.read_text())
    if field == "legacy_home":
        record[field] = value
        error = "unsupported_recovery_receipt_fields"
    else:
        record["snapshot"] = {**native_snapshot(), field: value}
        error = "unsupported_recovery_snapshot_fields"
    receipt.write_text(json.dumps(record))
    original_receipt = receipt.read_bytes()
    original_config = (home / "environments.toml").read_bytes()
    process(proc, 500001, 500001, home, nonce)

    with pytest.raises(RecoveryError, match=error):
        owner.status("run-1")
    with pytest.raises(RecoveryError, match=error):
        asyncio.run(owner.complete("run-1", native_snapshot()))
    with pytest.raises(RecoveryError, match=error):
        asyncio.run(owner.reconcile())
    assert receipt.read_bytes() == original_receipt
    assert (home / "environments.toml").read_bytes() == original_config
    assert signals == []


def test_startup_validates_every_receipt_before_cleanup(
    recovery: RecoveryFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    owner.begin_attempt("run-2", "d" * 32, FINGERPRINT)
    old_receipt = owner.receipts / "run-2.json"
    record = json.loads(old_receipt.read_text())
    record["snapshot"] = {"traces": []}
    old_receipt.write_text(json.dumps(record))
    process(proc, 500001, 500001, home, nonce)
    current_receipt = owner.receipts / "run-1.json"
    original_receipts = {
        receipt: receipt.read_bytes() for receipt in (current_receipt, old_receipt)
    }
    original_glob = Path.glob
    monkeypatch.setattr(
        Path,
        "glob",
        lambda directory, pattern: iter(sorted(original_glob(directory, pattern))),
    )

    with pytest.raises(RecoveryError, match="unsupported_recovery_snapshot_fields"):
        asyncio.run(owner.reconcile())
    assert signals == []
    assert (home / "environments.toml").is_file()
    for receipt, original in original_receipts.items():
        assert receipt.read_bytes() == original


def test_current_partial_snapshot_is_readable_at_compact_startup(
    recovery: RecoveryFixture,
) -> None:
    owner, _, _ = recovery
    register_turn(owner)
    receipt = owner.receipts / "run-1.json"
    record = json.loads(receipt.read_text())
    record["snapshot"] = {"events": [{"item_id": "partial-event"}]}
    receipt.write_text(json.dumps(record))

    controls = asyncio.run(owner.reconcile())["run-1"]
    assert controls == {"released": True, "session_id": SESSION}
    status = owner.status("run-1")
    assert status["execution_status"] == "interrupted"
    assert status["events"] == record["snapshot"]["events"]
    assert status["evidence_complete"] is False


def test_mounted_attempt_registry_keeps_codex_home_outside_durable_state(
    tmp_path: Path,
    recovery: RecoveryFixture,
) -> None:
    _, proc, _ = recovery
    durable = tmp_path / "durable"
    scratch = tmp_path / "scratch"
    owner = HarnessRecovery(durable, mounted_state=scratch, proc_root=proc)
    session_id = "b" * 32
    home = owner.session_home(session_id)
    owner.begin_attempt("run-1", session_id, "a" * 64)
    assert configured_home(home.parent, session_id) == home
    raw = "worktree-private-output"
    (home / "logs.sqlite").write_text(raw)
    assert not (durable / "run-1").exists()

    restored = HarnessRecovery(durable, mounted_state=scratch, proc_root=proc)
    controls = asyncio.run(restored.reconcile())["run-1"]
    assert controls == {"released": True, "session_id": session_id}
    status = restored.status("run-1")
    assert (home / "logs.sqlite").is_file() and raw not in json.dumps(status)
    assert not (home / "environments.toml").exists()
    restored.close_session(session_id)
    restored.close_session(session_id)
    assert not home.exists() and restored.session_closed(session_id)


def test_shared_v1_home_survives_turn_and_cannot_be_closed_while_next_registered(
    tmp_path: Path, recovery: RecoveryFixture
) -> None:
    _, proc, _ = recovery
    durable = tmp_path / "durable"
    scratch = tmp_path / "scratch"
    owner = HarnessRecovery(durable, mounted_state=scratch, proc_root=proc)
    session_id = "b" * 32
    home = owner.session_home(session_id)
    _, a = owner.begin_attempt("run-1", session_id, "a" * 64)
    configured_home(home.parent, session_id)
    rollout = home / "rollout.jsonl"
    rollout.write_text("одна история")
    result = asyncio.run(
        owner.complete("run-1", {**native_snapshot(), "continuation_safe": True})
    )
    assert result["released"] and result["continuation_safe"]
    assert rollout.read_text() == "одна история"
    assert not (home / "config.toml").exists()
    _, b = owner.begin_attempt("run-2", session_id, "c" * 64)
    assert a != b
    with pytest.raises(RecoveryError, match="harness_cleanup_unconfirmed"):
        owner.close_session(session_id)
    assert owner.status("run-1") == result
    assert rollout.is_file() and owner.session_closed(session_id)


def test_crash_after_routing_removal_does_not_lose_native_result(
    recovery: RecoveryFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    owner, _, _ = recovery
    home, _ = register_turn(owner)
    original = owner._write

    def crash_on_final(record: dict) -> None:
        if record["phase"] == "released":
            raise RecoveryError("simulated_crash")
        original(record)

    monkeypatch.setattr(owner, "_write", crash_on_final)
    failed = asyncio.run(owner.complete("run-1", native_snapshot()))
    assert failed["released"] is False
    assert failed["cleanup_error"] == "harness_receipt_write_failed"
    assert home.is_dir() and not (home / "environments.toml").exists()
    assert (
        json.loads((owner.receipts / "run-1.json").read_text())["phase"] == "releasing"
    )
    monkeypatch.setattr(owner, "_write", original)
    asyncio.run(owner.reconcile())
    result = owner.status("run-1")
    assert result["released"] and result["execution_status"] == "success"
    assert result["events"] == native_snapshot()["events"]


def test_unregistered_legacy_home_is_not_claimed_or_deleted(
    recovery: RecoveryFixture,
) -> None:
    owner, _, signals = recovery
    home = configured_home(owner.state, "legacy")
    with pytest.raises(RecoveryError, match="unregistered_attempt_home"):
        asyncio.run(owner.reconcile())
    assert home.exists()
    assert owner.status("legacy") is None
    assert signals == []


@pytest.mark.parametrize(
    ("field", "value"),
    [("version", "v0"), ("owner_nonce", int("1" * 64))],
)
def test_invalid_receipt_blocks_recovery_without_signalling(
    recovery: RecoveryFixture,
    field: str,
    value: object,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    receipt = owner.receipts / "run-1.json"
    record = json.loads(receipt.read_text())
    record[field] = value
    receipt.write_text(json.dumps(record))
    process(proc, 500001, 500001, home, nonce)

    with pytest.raises(RecoveryError, match="invalid_recovery_receipt"):
        asyncio.run(owner.reconcile())
    assert json.loads(receipt.read_text()) == record
    assert signals == []


@pytest.mark.parametrize("legacy_layout", ["receipt", "directory", "both"])
def test_early_v1_layout_blocks_recovery_without_signalling(
    recovery: RecoveryFixture, legacy_layout: str
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    receipt = owner.receipts / "run-1.json"
    if legacy_layout in {"directory", "both"}:
        home = home.rename(owner.mounted_state / "run-1")
    if legacy_layout in {"receipt", "both"}:
        record = json.loads(receipt.read_text())
        del record["shared_home"]
        receipt.write_text(json.dumps(record))
    original_receipt = receipt.read_bytes()
    original_config = (home / "environments.toml").read_bytes()
    process(proc, 500001, 500001, home, nonce)

    with pytest.raises(RecoveryError, match="unsupported_recovery_home_layout"):
        asyncio.run(owner.reconcile())
    assert receipt.read_bytes() == original_receipt
    assert (home / "environments.toml").read_bytes() == original_config
    assert (proc / "500001").is_dir()
    assert signals == []


def test_home_symlink_never_deletes_foreign_directory(
    recovery: RecoveryFixture, tmp_path: Path
) -> None:
    owner, _, _ = recovery
    home, _ = register_turn(owner)
    shutil.rmtree(home)
    foreign = tmp_path / "foreign"
    foreign.mkdir()
    (foreign / "keep").write_text("preserve")
    home.symlink_to(foreign, target_is_directory=True)
    with pytest.raises(RecoveryError, match="unsafe_recovery_path"):
        asyncio.run(owner.reconcile())
    assert owner.status("run-1")["released"] is False
    assert (foreign / "keep").read_text() == "preserve"


def test_snapshot_bounds_mark_evidence_truncation(
    recovery: RecoveryFixture,
) -> None:
    owner, _, _ = recovery
    register_turn(owner)
    snapshot = native_snapshot()
    snapshot["events"] = [{"value": "x" * 200_000}] * 6
    result = asyncio.run(owner.complete("run-1", snapshot))
    assert result["released"] is True
    assert result["evidence_complete"] is False
    assert len(result["events"]) == 2
    assert (owner.receipts / "run-1.json").stat().st_size <= 1_048_576


def test_compact_startup_keeps_full_evidence_only_in_receipt(
    recovery: RecoveryFixture,
) -> None:
    owner, _, _ = recovery
    register_turn(owner)
    asyncio.run(owner.complete("run-1", native_snapshot()))
    controls = asyncio.run(owner.reconcile())["run-1"]
    assert controls == {"released": True, "session_id": SESSION}
    assert owner.status("run-1")["events"] == native_snapshot()["events"]


def test_foreign_uid_environment_is_not_read(recovery: RecoveryFixture) -> None:
    owner, proc, signals = recovery
    home, _ = register_turn(owner)
    process(proc, 500001, 500001, home, "other", uid=os.getuid() + 1)
    (proc / "500001/environ").unlink()
    assert asyncio.run(owner.reconcile())["run-1"]["released"]
    assert signals == []
    assert (proc / "500001").exists()


def test_unreadable_own_process_marker_cannot_prove_absence(
    recovery: RecoveryFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from services.harness import recovery as module

    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce)

    def denied(*args: object) -> None:
        raise PermissionError("simulated process hardening")

    monkeypatch.setattr(module, "_markers", denied)
    assert asyncio.run(owner.reconcile())["run-1"]["released"] is False
    assert signals == []
    assert home.exists()


@pytest.mark.parametrize("stop_fails", [False, True])
def test_initial_receipt_write_failure_still_attempts_stop_and_retains_home(
    recovery: RecoveryFixture, monkeypatch: pytest.MonkeyPatch, stop_fails: bool
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce)

    def disk_full(record: dict) -> None:
        raise RecoveryError("recovery_storage_failed")

    def signal_failed(identity: ProcessIdentity, number: int) -> None:
        signals.append((identity.pid, number))
        raise RecoveryError("process_stop_failed")

    monkeypatch.setattr(owner, "_write", disk_full)
    if stop_fails:
        monkeypatch.setattr(owner, "send_signal", signal_failed)
    failed = asyncio.run(owner.complete("run-1", native_snapshot()))
    assert signals == [(500001, signal.SIGTERM)]
    assert (proc / "500001").exists() is stop_fails
    assert (home / "environments.toml").exists()
    assert failed["released"] is False
    assert failed["execution_status"] == "success"
    assert failed["cleanup_error"] == "harness_receipt_write_failed"
    assert (
        json.loads((owner.receipts / "run-1.json").read_text())["phase"] == "registered"
    )


def test_version_probe_cannot_anchor_session_ownership(
    recovery: RecoveryFixture,
) -> None:
    owner, proc, signals = recovery
    home, nonce = register_turn(owner)
    process(proc, 500001, 500001, home, nonce, arguments=("--version",))
    assert not asyncio.run(owner.reconcile())["run-1"]["released"]
    assert (home / "environments.toml").is_file()
    assert signals == []

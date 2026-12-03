"""Диагностика mounted probe при неполной очистке среды."""

import asyncio
import json
from pathlib import Path

import pytest

from tests.infra import mounted_probe


def test_mount_failure_remains_visible_when_cleanup_also_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = []

    class Session:
        session_id = "session-under-test"

        async def mount(self) -> dict[str, str]:
            return {"state": "ready", "mode": "rw"}

        async def close(self) -> None:
            raise OSError("sensitive transport detail")

    class Client:
        def __init__(self, gateway: str, token: str, *, timeout: float) -> None:
            pass

        async def __aenter__(self) -> "Client":
            return self

        async def __aexit__(self, *error: object) -> None:
            pass

        def session(
            self, folder: Path, *, profile: str, mode: str, write_limit: int
        ) -> Session:
            assert (
                folder / "container-marker.txt"
            ).read_bytes() == mounted_probe.MARKER
            return Session()

    def broken_inspect(project: str, session_id: str, mode: str) -> str:
        raise mounted_probe.ProbeError("agent_actual_sshfs_mount")

    def remaining(project: str, session_id: str) -> tuple[list[str], list[str]]:
        calls.append((project, session_id))
        return [], ["unreleased-workspace"]

    monkeypatch.setattr(mounted_probe, "MountedClient", Client)
    monkeypatch.setattr(mounted_probe, "_inspect_mount", broken_inspect)
    monkeypatch.setattr(mounted_probe, "_resources", remaining)
    report: dict = {"checks": [], "cleanup": {}}

    with pytest.raises(mounted_probe.ProbeError, match="^agent_actual_sshfs_mount$"):
        asyncio.run(
            mounted_probe._probe(
                "http://127.0.0.1:8080", "test-token", "probe-project", report
            )
        )

    assert calls == [("probe-project", "session-under-test")]
    assert report["cleanup"] == {
        "rw": {
            "confirmed": False,
            "close_error": "OSError",
            "sandbox_absent": True,
            "volume_absent": False,
        }
    }


def test_trace_keeps_only_ordered_run_metadata(tmp_path: Path) -> None:
    hidden = "private-payload"
    result = {
        "session_id": "session",
        "run_id": "run",
        "trace_id": "trace",
        "provider_profile": "mock",
        "model": "mock-codex",
        "started_at": "2026-11-21T00:00:00+00:00",
        "finished_at": "2026-11-21T00:00:01+00:00",
        "duration_s": 1.0,
        "execution_status": "cancelled",
        "collection_status": "complete",
        "writers_stopped": True,
        "proxy_closed": True,
        "errors": [{"stage": "execution", "code": "cancelled", "message": hidden}],
        "tokens": {"actual": None, "reserved": 20, "inference_token": hidden},
        "provider_snapshot": {"endpoint": hidden},
        "evidence": {"output": hidden},
    }
    events = [
        {"seq": 1, "type": "message", "text": hidden},
        {
            "seq": 2,
            "type": "tool",
            "tool": {"exit_code": 0, "phase": "completed", "cmd": hidden},
        },
        {"seq": 3, "type": "result", "result": result},
    ]
    path = tmp_path / "cancel.jsonl"
    mounted_probe._save_trace(path, events, result, scenario="client_cancel")
    saved = path.read_text()
    assert hidden not in saved
    message, tool, final = map(json.loads, saved.splitlines())
    assert [entry["seq"] for entry in (message, tool, final)] == [1, 2, 3]
    assert {
        (entry["session_id"], entry["run_id"], entry["trace_id"])
        for entry in (message, tool, final)
    } == {("session", "run", "trace")}
    assert tool["tool"] == {"exit_code": 0, "phase": "completed"}
    assert final["scenario"] == "client_cancel"
    assert final["result"]["execution_status"] == "cancelled"
    assert final["result"]["tokens"] == {"actual": None, "reserved": 20}

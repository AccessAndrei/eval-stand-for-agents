"""HTTP-связка receipt/слота; Linux-доказательства проверяются отдельно."""

import asyncio
import json
import shutil
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer, make_mocked_request

from contracts.tool_evidence import (
    MAX_RULES_BYTES,
    CommandEvidenceRule,
    load_command_evidence_rules,
)
from services.harness import server, settings

TOKEN = "management-test-token-not-secret-0000"
AUTH = {"Authorization": "Bearer " + TOKEN}
V1 = {"version": "v1"}


@pytest.fixture(autouse=True)
def version_log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    executable = tmp_path / "codex"
    log = tmp_path / "version.log"
    executable.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        "from pathlib import Path\n"
        'assert sys.argv[1:] == ["--version"]\n'
        f"with Path({str(log)!r}).open('a') as calls:\n"
        "    calls.write('--version\\n')\n"
        f"print('codex-cli {settings.VERSION}')\n"
    )
    executable.chmod(0o700)
    monkeypatch.setattr(settings, "CODEX_EXECUTABLE", str(executable))
    return log


class FakeRecovery:
    records: dict[str, dict] = {}

    def __init__(self, state: Path, *, mounted_state: Path) -> None:
        self.state = state
        self.mounted_state = mounted_state
        self.closed: set[str] = set()

    def session_home(self, session_id: str) -> Path:
        return self.mounted_state / ".sessions" / session_id

    def session_closed(self, session_id: str) -> bool:
        return session_id in self.closed

    def close_session(self, session_id: str) -> None:
        self.closed.add(session_id)
        home = self.session_home(session_id)
        if home.is_dir():
            shutil.rmtree(home)

    async def reconcile(self) -> dict:
        return {
            run_id: {"released": record["released"], "session_id": record["session_id"]}
            for run_id, record in self.records.items()
        }

    def status(self, run_id: str) -> dict | None:
        return self.records.get(run_id)

    def begin_attempt(
        self, run_id: str, session_id: str, fingerprint: str
    ) -> tuple[Path, str]:
        self.records[run_id] = {
            "done": False,
            "released": False,
            "version": "v1",
            "session_id": session_id,
            "request_fingerprint": fingerprint,
        }
        return self.session_home(session_id), "private-attempt-owner"

    async def complete(self, run_id: str, snapshot: dict) -> dict:
        home = self.session_home(self.records[run_id]["session_id"])
        for name in ("config.toml", "environments.toml", "models.json"):
            (home / name).unlink(missing_ok=True)
        self.records[run_id] = {
            **self.records[run_id],
            **snapshot,
            "done": True,
            "released": True,
        }
        return self.records[run_id]


class FakeAdapter:
    calls = 0
    owner_seen = False
    continuations: list[tuple[Path, str | None, str]] = []

    def __init__(
        self,
        secrets: tuple[str, ...],
        *,
        resume_thread_id: str | None = None,
        command_evidence_rule: CommandEvidenceRule | None = None,
    ) -> None:
        self.released = False
        self.secrets = secrets
        self.resume_thread_id = resume_thread_id

    def snapshot(self) -> dict:
        snapshot = {
            "execution_status": "success",
            "released": self.released,
            "events": [],
            "evidence_complete": True,
            "messages": [{"item_id": "greeting", "text": "ответ из /work"}],
            "thread_id": self.resume_thread_id or "native-thread",
            "turn_id": "native-turn" if self.released else None,
            "continuation_safe": self.released,
        }
        return snapshot

    async def run(
        self, prompt: str, model: str, home: Path, env: dict, timeout: int
    ) -> dict:
        type(self).calls += 1
        type(self).owner_seen = env["EVAL_STAND_ATTEMPT_OWNER"] in self.secrets
        assert Path(env["CODEX_HOME"]) == home
        history = home / "sessions"
        if self.resume_thread_id is None:
            history.mkdir(mode=0o700)
            (history / "rollout.jsonl").write_text("native-private-output")
        else:
            assert (history / "rollout.jsonl").read_text() == "native-private-output"
        self.continuations.append(
            (home, self.resume_thread_id, env["STAND_INFERENCE_TOKEN"])
        )
        await asyncio.sleep(0)
        self.released = True
        return self.snapshot()

    async def cancel(self) -> None:
        self.released = True


def launch(session_id: str = "a" * 32, run_id: str = "b" * 32) -> dict:
    return {
        **V1,
        "request": {
            "version": "v1",
            "session_id": session_id,
            "run_id": run_id,
            "prompt": "task",
            "timeout_s": 10,
        },
        "project_id": "test",
        "handle": "f" * 48,
        "model": "mock-codex",
        "proxy_url": "http://proxy",
        "inference_token": "fake-inference-token",
        "command_evidence_rule": None,
    }


def test_private_launch_validates_and_binds_command_evidence_rule() -> None:
    data = launch()
    session_id, no_rule_fingerprint, rule = server.mounted_launch(data)
    assert session_id == data["request"]["session_id"] and rule is None

    raw_rule = {"command_kind": "checked_command", "command": "pwd", "cwd": "/work"}
    configured = {**data, "command_evidence_rule": raw_rule}
    _, configured_fingerprint, rule = server.mounted_launch(configured)
    assert rule == CommandEvidenceRule("checked_command", "pwd", "/work")
    assert configured_fingerprint != no_rule_fingerprint

    for rejected in (
        {key: value for key, value in data.items() if key != "command_evidence_rule"},
        {**data, "command_evidence_rule": {**raw_rule, "command_kind": "_checked"}},
        {**data, "command_evidence_rule": {**raw_rule, "cwd": "/work/../private"}},
        {**data, "command_evidence_rule": {**raw_rule, "command": "x" * 16_385}},
        {**data, "command_evidence_rule": {**raw_rule, "extra": True}},
    ):
        with pytest.raises(web.HTTPBadRequest):
            server.mounted_launch(rejected)


def test_command_evidence_registry_requires_a_bounded_unique_mapping(
    tmp_path: Path,
) -> None:
    config = tmp_path / "rule-map.json"
    rule = '{"command_kind":"checked_command","command":"pwd","cwd":"/work"}'
    config.write_text(f'{{"exercise":{rule}}}')
    assert load_command_evidence_rules(config) == {
        "exercise": CommandEvidenceRule("checked_command", "pwd", "/work")
    }

    for rejected in (
        f'{{"exercise":{rule},"exercise":{rule}}}',
        f'{{"bad id":{rule}}}',
        '["exercise"]',
        " " * (MAX_RULES_BYTES + 1),
    ):
        config.write_text(rejected)
        with pytest.raises(ValueError):
            load_command_evidence_rules(config)


def test_mounted_messages_remain_ephemeral_after_completion_and_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(server, "HarnessRecovery", FakeRecovery)
    monkeypatch.setattr(server, "Adapter", FakeAdapter)
    FakeRecovery.records = {}
    FakeAdapter.calls = 0
    mounted_root = tmp_path / "volatile"
    durable = tmp_path / "durable"
    session_id, run_id = "b" * 32, "c" * 32
    run_path = f"/v1/sessions/{session_id}/runs/{run_id}"
    home = mounted_root / ".sessions" / session_id
    data = {
        **launch(),
        "handle": "a" * 48,
        "request": {
            "version": "v1",
            "session_id": session_id,
            "run_id": run_id,
            "prompt": "прочитай каталог",
            "timeout_s": 10,
        },
    }

    async def scenario() -> None:
        async with TestClient(
            TestServer(
                server.create_app(
                    TOKEN, durable, "http://manager", TOKEN, mounted_state=mounted_root
                )
            )
        ) as client:
            for version in (None, "v0"):
                unversioned = {
                    key: value for key, value in data.items() if key != "version"
                }
                if version is not None:
                    unversioned["version"] = version
                assert (
                    await client.post("/v1/runs", json=unversioned, headers=AUTH)
                ).status == 400
            accepted = await client.post("/v1/runs", json=data, headers=AUTH)
            assert accepted.status == 202
            assert await accepted.json() == {**V1, "run_id": run_id, "accepted": True}
            async with asyncio.timeout(2):
                while True:
                    terminal = await (await client.get(run_path, headers=AUTH)).json()
                    if terminal["done"]:
                        break
                    await asyncio.sleep(0.01)
            assert terminal["released"]
            assert FakeAdapter.owner_seen
            assert terminal["messages"] == [
                {"item_id": "greeting", "text": "ответ из /work"}
            ]
            assert terminal["run_id"] == run_id and terminal["session_id"] == session_id
            assert "messages" not in FakeRecovery.records[run_id]
            assert "request_fingerprint" not in terminal
            assert not (durable / run_id).exists()
            assert (home / "sessions/rollout.jsonl").is_file()
            assert not (home / "environments.toml").exists()
            assert (await client.get(f"/v0/runs/{run_id}", headers=AUTH)).status == 404
            assert (
                await client.post(f"/v0/runs/{run_id}/cancel", headers=AUTH)
            ).status == 404
            changed = {
                **data,
                "request": {**data["request"], "prompt": "другой запрос"},
            }
            assert (
                await client.post("/v1/runs", json=changed, headers=AUTH)
            ).status == 409
        async with TestClient(
            TestServer(
                server.create_app(
                    TOKEN, durable, "http://manager", TOKEN, mounted_state=mounted_root
                )
            )
        ) as client:
            assert (
                await client.post("/v1/runs", json=data, headers=AUTH)
            ).status == 200
            recovered = await (
                await client.post(run_path + "/cancel", json=V1, headers=AUTH)
            ).json()
            assert recovered == {**terminal, "messages": []}
            assert FakeAdapter.calls == 1
            changed = {**data, "request": {**data["request"], "run_id": "d" * 32}}
            refused = await client.post("/v1/runs", json=changed, headers=AUTH)
            assert refused.status == 409
            for _ in range(2):
                closed = await client.delete(f"/v1/sessions/{session_id}", headers=AUTH)
                assert await closed.json() == {**V1, "cleanup_status": "success"}
            assert not home.exists()

    asyncio.run(scenario())


def test_unconfirmed_receipt_blocks_new_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(server, "HarnessRecovery", FakeRecovery)
    monkeypatch.setattr(server, "Adapter", FakeAdapter)
    FakeRecovery.records = {"old": {"released": False, "session_id": "e" * 32}}

    async def scenario() -> None:
        async with TestClient(
            TestServer(
                server.create_app(
                    TOKEN,
                    tmp_path / "durable",
                    "http://manager",
                    TOKEN,
                    mounted_state=tmp_path / "scratch",
                )
            )
        ) as client:
            assert (await client.get("/health", headers=AUTH)).status == 503
            assert (
                await client.post("/v1/runs", json=launch(), headers=AUTH)
            ).status == 409

    asyncio.run(scenario())


def test_harness_applies_configured_session_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        finish = asyncio.Event()

        class BlockingAdapter(FakeAdapter):
            async def run(
                self, prompt: str, model: str, home: Path, env: dict, timeout: int
            ) -> dict:
                await finish.wait()
                return await super().run(prompt, model, home, env, timeout)

        FakeRecovery.records = {}
        monkeypatch.setattr(server, "HarnessRecovery", FakeRecovery)
        monkeypatch.setattr(server, "Adapter", BlockingAdapter)
        app = server.create_app(
            TOKEN,
            tmp_path / "durable",
            "http://manager",
            TOKEN,
            mounted_state=tmp_path / "scratch",
            session_slots="4",
        )

        async def send(payload: dict) -> int:
            request = make_mocked_request("POST", "/v1/runs", headers=AUTH, app=app)
            request.json = AsyncMock(return_value=payload)
            return (await app._handle(request)).status

        app.freeze()
        await app.startup()
        try:
            for index in range(4):
                assert await send(launch(f"{index:032x}", f"{index + 9:032x}")) == 202
            response = await app._handle(
                make_mocked_request("GET", "/health", headers=AUTH, app=app)
            )
            assert response.status == 200
            assert json.loads(response.body)["busy"] is True
            assert await send(launch("f" * 32, "e" * 32)) == 409
        finally:
            finish.set()
            await app.shutdown()
        assert len(FakeRecovery.records) == 4

    asyncio.run(scenario())


def test_harness_admits_overlapping_turns_only_in_distinct_sessions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario() -> None:
        session_a, session_b = "a" * 32, "b" * 32
        run_a, run_b = "c" * 32, "d" * 32
        entered = {session_id: asyncio.Event() for session_id in (session_a, session_b)}
        finish = {session_id: asyncio.Event() for session_id in entered}

        class BlockingAdapter(FakeAdapter):
            async def run(
                self, prompt: str, model: str, home: Path, env: dict, timeout: int
            ) -> dict:
                entered[home.name].set()
                await finish[home.name].wait()
                return await super().run(prompt, model, home, env, timeout)

        FakeRecovery.records = {}
        BlockingAdapter.continuations = []
        monkeypatch.setattr(server, "HarnessRecovery", FakeRecovery)
        monkeypatch.setattr(server, "Adapter", BlockingAdapter)
        scratch = tmp_path / "scratch"
        app = server.create_app(
            TOKEN, tmp_path / "durable", "http://manager", TOKEN, mounted_state=scratch
        )
        first = launch(session_a, run_a)
        second = {
            **launch(session_b, run_b),
            "handle": "0" * 48,
            "inference_token": "second-inference-token",
        }

        async with TestClient(TestServer(app)) as client:
            try:
                async with asyncio.timeout(4):
                    assert (
                        await client.post("/v1/runs", json=first, headers=AUTH)
                    ).status == 202
                    await entered[session_a].wait()
                    available = await (await client.get("/health", headers=AUTH)).json()
                    assert available == {
                        **V1,
                        "status": "ready",
                        "ready": True,
                        "busy": False,
                    }
                    same_session = launch(session_a, "e" * 32)
                    assert (
                        await client.post("/v1/runs", json=same_session, headers=AUTH)
                    ).status == 409
                    assert (
                        await client.post("/v1/runs", json=second, headers=AUTH)
                    ).status == 202
                    await entered[session_b].wait()
                    for session_id, run_id in ((session_a, run_a), (session_b, run_b)):
                        endpoint = f"/v1/sessions/{session_id}/runs/{run_id}"
                        state = await (await client.get(endpoint, headers=AUTH)).json()
                        assert state["done"] is False
                    third = launch("e" * 32, "f" * 32)
                    assert (
                        await client.post("/v1/runs", json=third, headers=AUTH)
                    ).status == 409
                    saturated = await (await client.get("/health", headers=AUTH)).json()
                    assert saturated == {
                        **V1,
                        "status": "ready",
                        "ready": False,
                        "busy": True,
                    }
            finally:
                for signal in finish.values():
                    signal.set()

        for session_id, run_id in ((session_a, run_a), (session_b, run_b)):
            assert FakeRecovery.records[run_id]["session_id"] == session_id
            assert FakeRecovery.records[run_id]["released"] is True
        assert set(BlockingAdapter.continuations) == {
            (scratch / ".sessions" / session_a, None, first["inference_token"]),
            (scratch / ".sessions" / session_b, None, second["inference_token"]),
        }

    asyncio.run(scenario())


def test_mounted_turns_share_only_session_home_and_keep_scoped_receipts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, version_log: Path
) -> None:
    monkeypatch.setattr(server, "HarnessRecovery", FakeRecovery)
    monkeypatch.setattr(server, "Adapter", FakeAdapter)
    FakeRecovery.records = {}
    FakeAdapter.continuations = []
    session_id = "a" * 32
    path = f"/v1/sessions/{session_id}"
    scratch = tmp_path / "scratch"

    def data(run_id: str, inference: str) -> dict:
        return {
            **launch(),
            "handle": "f" * 48,
            "inference_token": inference,
            "request": {
                "version": "v1",
                "session_id": session_id,
                "run_id": run_id,
                "prompt": "продолжение",
                "timeout_s": 10,
            },
        }

    async def terminal(client: TestClient, endpoint: str) -> dict:
        async with asyncio.timeout(2):
            while True:
                response = await client.get(endpoint, headers=AUTH)
                value = await response.json()
                if value["done"]:
                    return value
                await asyncio.sleep(0.01)

    async def scenario() -> None:
        app = server.create_app(
            TOKEN, tmp_path / "durable", "http://manager", TOKEN, mounted_state=scratch
        )
        async with TestClient(TestServer(app)) as client:
            first, second = "b" * 32, "c" * 32
            assert (
                await client.post("/v1/runs", json=data(first, "lease-a"), headers=AUTH)
            ).status == 202
            old = await terminal(client, f"{path}/runs/{first}")
            assert old["released"] and old["continuation_safe"]
            assert (
                await client.post(
                    "/v1/runs", json=data(second, "lease-b"), headers=AUTH
                )
            ).status == 202
            new = await terminal(client, f"{path}/runs/{second}")
            assert new["released"] and new["thread_id"] == old["thread_id"]
            assert (
                new["harness_provenance"]
                == old["harness_provenance"]
                == {
                    "name": "codex",
                    "version": settings.VERSION,
                    "commit": settings.COMMIT,
                }
            )
            home = scratch / ".sessions" / session_id
            assert FakeAdapter.continuations == [
                (home, None, "lease-a"),
                (home, old["thread_id"], "lease-b"),
            ]
            assert (
                await (await client.get(f"{path}/runs/{first}", headers=AUTH)).json()
                == old
            )
            wrong = f"/v1/sessions/{'d' * 32}/runs/{first}"
            assert (await client.get(wrong, headers=AUTH)).status == 404
            assert (
                await client.post(wrong + "/cancel", json=V1, headers=AUTH)
            ).status == 404
            assert (await client.get(f"/v1/runs/{first}", headers=AUTH)).status == 404
            assert (await client.delete(path, headers=AUTH)).status == 200
            assert not home.exists()
            after_close = await (
                await client.get(f"{path}/runs/{first}", headers=AUTH)
            ).json()
            assert after_close == {**old, "messages": []}
            late = await client.post(
                "/v1/runs", json=data("e" * 32, "lease-c"), headers=AUTH
            )
            assert late.status == 409

    asyncio.run(scenario())
    assert version_log.read_text().splitlines() == ["--version"]


@pytest.mark.parametrize(
    ("program", "failure"),
    [
        (None, FileNotFoundError),
        ("pass", ValueError),
        ("print('codex-cli 0.0.0')", ValueError),
        (f"print('codex-cli {settings.VERSION}'); raise SystemExit(1)", ValueError),
        ("import time; time.sleep(30)", TimeoutError),
    ],
)
def test_codex_probe_failure_aborts_harness_startup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    program: str | None,
    failure: type[Exception],
) -> None:
    executable = Path(settings.CODEX_EXECUTABLE)
    if program is None:
        executable.unlink()
    else:
        executable.write_text(f"#!{sys.executable}\n{program}\n")
    if failure is TimeoutError:
        monkeypatch.setattr(settings, "CODEX_VERSION_TIMEOUT_S", 0.1)

    async def scenario() -> None:
        app = server.create_app(
            TOKEN,
            tmp_path / "durable",
            "http://manager",
            TOKEN,
            mounted_state=tmp_path / "scratch",
        )
        app.freeze()
        with pytest.raises(failure):
            await app.startup()

    asyncio.run(scenario())


def test_cancel_stops_active_run_even_if_receipt_becomes_unreadable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class UnreadableRecovery(FakeRecovery):
        def status(self, run_id: str) -> dict | None:
            record = super().status(run_id)
            if record is not None and not record["done"]:
                raise server.RecoveryError("receipt_unreadable")
            return record

    async def scenario() -> None:
        stopped = asyncio.Event()

        class BlockingAdapter(FakeAdapter):
            async def run(
                self, prompt: str, model: str, home: Path, env: dict, timeout: int
            ) -> dict:
                await stopped.wait()
                self.released = True
                return self.snapshot()

            async def cancel(self) -> None:
                stopped.set()

        UnreadableRecovery.records = {}
        monkeypatch.setattr(server, "HarnessRecovery", UnreadableRecovery)
        monkeypatch.setattr(server, "Adapter", BlockingAdapter)
        async with TestClient(
            TestServer(
                server.create_app(
                    TOKEN,
                    tmp_path / "durable",
                    "http://manager",
                    TOKEN,
                    mounted_state=tmp_path / "scratch",
                )
            )
        ) as client:
            assert (
                await client.post("/v1/runs", json=launch(), headers=AUTH)
            ).status == 202
            assert (
                await client.post(
                    f"/v1/sessions/{'c' * 32}/runs/{'b' * 32}/cancel",
                    json=V1,
                    headers=AUTH,
                )
            ).status == 404
            assert not stopped.is_set()
            cancel_path = f"/v1/sessions/{'a' * 32}/runs/{'b' * 32}/cancel"
            for invalid in ({}, {"version": "v0"}):
                refused = await client.post(cancel_path, json=invalid, headers=AUTH)
                assert refused.status == 400
                assert not stopped.is_set()
            assert (await client.post(cancel_path, json=V1, headers=AUTH)).status == 200
            assert stopped.is_set()

    asyncio.run(scenario())


def test_mounted_close_fences_session_even_when_cleanup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class FailFirstClose(FakeRecovery):
        def close_session(self, session_id: str) -> None:
            if not self.closed:
                self.closed.add("injected-failure")
                raise server.RecoveryError("harness_cleanup_unconfirmed")
            super().close_session(session_id)

    async def scenario() -> None:
        stopped = asyncio.Event()

        class BlockingAdapter(FakeAdapter):
            async def run(
                self, prompt: str, model: str, home: Path, env: dict, timeout: int
            ) -> dict:
                await stopped.wait()
                return await super().run(prompt, model, home, env, timeout)

            async def cancel(self) -> None:
                stopped.set()

        FailFirstClose.records = {}
        monkeypatch.setattr(server, "HarnessRecovery", FailFirstClose)
        monkeypatch.setattr(server, "Adapter", BlockingAdapter)
        session_id, run_id = "a" * 32, "b" * 32
        path = f"/v1/sessions/{session_id}"
        launched = {
            **launch(),
            "handle": "f" * 48,
            "request": {
                "version": "v1",
                "session_id": session_id,
                "run_id": run_id,
                "prompt": "запусти команду",
                "timeout_s": 10,
            },
        }
        app = server.create_app(
            TOKEN,
            tmp_path / "durable",
            "http://manager",
            TOKEN,
            mounted_state=tmp_path / "scratch",
        )
        async with TestClient(TestServer(app)) as client:
            assert (
                await client.post("/v1/runs", json=launched, headers=AUTH)
            ).status == 202
            assert (await client.delete(path, headers=AUTH)).status == 409
            wrong = f"/v1/sessions/{'c' * 32}/runs/{run_id}/cancel"
            assert (await client.post(wrong, json=V1, headers=AUTH)).status == 404
            assert not stopped.is_set()
            assert (
                await client.post(f"{path}/runs/{run_id}/cancel", json=V1, headers=AUTH)
            ).status == 200
            async with asyncio.timeout(2):
                while True:
                    response = await client.get(f"{path}/runs/{run_id}", headers=AUTH)
                    if (await response.json())["done"]:
                        break
                    await asyncio.sleep(0.01)
            assert (await client.delete(path, headers=AUTH)).status == 503
            next_run = {
                **launched,
                "request": {**launched["request"], "run_id": "d" * 32},
            }
            assert (
                await client.post("/v1/runs", json=next_run, headers=AUTH)
            ).status == 409
            assert (await client.delete(path, headers=AUTH)).status == 200

    asyncio.run(scenario())


def test_returned_persistence_failure_is_terminal_but_does_not_free_slot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FailingRecovery(FakeRecovery):
        async def complete(self, run_id: str, snapshot: dict) -> dict:
            return {
                **snapshot,
                "done": True,
                "released": False,
                "cleanup_error": "harness_receipt_write_failed",
            }

    monkeypatch.setattr(server, "HarnessRecovery", FailingRecovery)
    monkeypatch.setattr(server, "Adapter", FakeAdapter)
    FailingRecovery.records = {}

    async def scenario() -> None:
        async with TestClient(
            TestServer(
                server.create_app(
                    TOKEN,
                    tmp_path / "durable",
                    "http://manager",
                    TOKEN,
                    mounted_state=tmp_path / "scratch",
                )
            )
        ) as client:
            await client.post("/v1/runs", json=launch(), headers=AUTH)
            for _ in range(10):
                result = await (
                    await client.get(
                        f"/v1/sessions/{'a' * 32}/runs/{'b' * 32}", headers=AUTH
                    )
                ).json()
                if result["done"]:
                    break
                await asyncio.sleep(0.01)
            assert result["done"] and not result["released"]
            assert result["cleanup_error"] == "harness_receipt_write_failed"
            another = launch(session_id="d" * 32, run_id="c" * 32)
            assert (
                await client.post("/v1/runs", json=another, headers=AUTH)
            ).status == 409

    asyncio.run(scenario())

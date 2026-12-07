import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from nicegui.testing import user_simulation

from client import gui


class _Session:
    def __init__(self) -> None:
        self.after: list[int] = []
        self.started: list[tuple[str, str, int]] = []
        self.cancelled: list[str] = []
        self.checked: list[str] = []
        self.closed = False
        self.close_ok = True
        self.partial_write = False
        self.history_gap = False
        self.mode = "rw"
        self.result: dict[str, object] = {
            "execution_status": "success",
            "collection_status": "complete",
            "writers_stopped": True,
            "continuation_ready": True,
        }

    async def mount(self) -> None:
        pass

    async def start_run(
        self, prompt: str, *, timeout_s: int, run_id: str
    ) -> dict[str, str]:
        self.started.append((run_id, prompt, timeout_s))
        return {"run_id": run_id}

    async def events(
        self, run_id: str, *, after: int, timeout: float
    ) -> AsyncIterator[dict[str, object]]:
        assert run_id == self.started[0][0]
        self.after.append(after)
        if after == 0:
            yield {"seq": 1, "type": "message", "text": "Первая часть"}
            raise OSError("private_test_detail")
        if self.history_gap:
            raise _HistoryGap({"state": "terminal", "result": self.result})
        yield {"seq": 2, "type": "message", "text": "Вторая часть"}
        yield {
            "seq": 3,
            "type": "tool",
            "tool": {"type": "commandExecution", "phase": "completed", "exit_code": 0},
        }
        yield {"seq": 4, "type": "result", "result": self.result}

    async def run_status(self, run_id: str) -> dict[str, object]:
        self.checked.append(run_id)
        return {"state": "terminal", "result": self.result}

    async def cancel_run(self, run_id: str) -> None:
        self.cancelled.append(run_id)

    async def close(self) -> SimpleNamespace:
        self.closed = True
        return SimpleNamespace(ok=self.close_ok, partial_write=self.partial_write)


class _Client:
    def __init__(self, session: _Session) -> None:
        self._session = session
        self.opened: list[tuple[Path, str, str]] = []
        self.exited = False

    async def __aenter__(self) -> "_Client":
        return self

    async def __aexit__(self, *exception: object) -> None:
        self.exited = True

    def session(self, root: Path, *, profile: str, mode: str) -> _Session:
        self.opened.append((root, profile, mode))
        self._session.mode = mode
        return self._session


class _HistoryGap(Exception):
    code = "history_unavailable"
    earliest_seq = 4

    def __init__(self, run_status: dict[str, object]) -> None:
        self.run_status = run_status


def test_web_chat_reloads_current_session_and_switches_folder_after_close(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    first, second = tmp_path / "alpha", tmp_path / "beta"
    first.mkdir()
    second.mkdir()
    session = _Session()
    first_client, second_client = _Client(session), _Client(_Session())
    mounted = iter((first_client, second_client))
    monkeypatch.setattr(gui, "MountedClient", lambda address, token: next(mounted))
    desktop = gui._WebClient(
        "http://127.0.0.1:8080", "test-token", (first, second), "mock"
    )

    async def scenario() -> None:
        async with user_simulation(lambda: gui._ChatPage(desktop)) as user:
            initial_page = await user.open("/")
            user.find("Подключить").click()
            await user.should_see("Папка подключена в /work (rw).")
            (close_button,) = user.find("Закрыть сессию").elements
            previous_close = {
                "id": close_button.id,
                "listener_id": next(iter(close_button._event_listeners)),
                "args": [],
            }
            await user.should_not_see("Подключить")
            user.find("Сообщение агенту").type("Измени файл")
            user.find("Отправить").click()
            await user.should_see("Первая часть")
            await user.should_see("Возобновить поток")

            assert await user.open("/") is not initial_page
            await user.should_see("Измени файл")
            await user.should_see("Первая часть")
            await user.should_see("Возобновить поток")
            await user.should_not_see("Подключить")
            desktop.connect(
                second, "mock", "ro"
            )  # The guard also rejects stale UI events.
            assert not second_client.opened

            user.find("Отменить запуск").click()
            await user.should_see("Запрос на отмену принят.")
            user.find("Возобновить поток").click()
            await user.should_see("Вторая часть")
            await user.should_see("Команда завершилась (код 0).")
            await user.should_see("Запуск завершён (успех).")
            user.find("Закрыть сессию").click()
            await user.should_see("Сессия закрыта.")
            await user.should_see("Вторая часть")
            assert session.closed

            user.find("Папка").click()
            user.find(str(second)).click()
            user.find("Режим").click()
            user.find("Только чтение").click()
            user.find("Подключить").click()
            await user.should_see("Папка подключена в /work (ro).")
            initial_page.handle_event(previous_close)
            await user.should_see("Папка подключена в /work (ro).")
            await user.should_not_see("Первая часть")
            await user.should_not_see("Вторая часть")

            await desktop.close()
        assert first_client.opened == [(first, "mock", "rw")]
        assert second_client.opened == [(second, "mock", "ro")]
        assert session.after == [0, 1]
        assert session.cancelled == [session.started[0][0]]

    asyncio.run(scenario())


def test_web_chat_blocks_another_mount_after_unconfirmed_cleanup(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    session = _Session()
    session.close_ok = False
    client = _Client(session)
    monkeypatch.setattr(gui, "MountedClient", lambda address, token: client)
    desktop = gui._WebClient("http://127.0.0.1:8080", "test-token", (tmp_path,), "mock")

    async def scenario() -> None:
        async with user_simulation(lambda: gui._ChatPage(desktop)) as user:
            await user.open("/")
            user.find("Подключить").click()
            await user.should_see("Папка подключена в /work (rw).")
            user.find("Закрыть сессию").click()
            await user.should_see("Освобождение сессии не подтверждено.")
            await user.should_not_see("Подключить")
            await user.open("/")
            await user.should_see("Освобождение сессии не подтверждено.")
            await user.should_not_see("Подключить")
        assert client.opened == [(tmp_path, "mock", "rw")]

    asyncio.run(scenario())


_ChatUI = tuple[gui._Chat, _Session, _Client, list[tuple[str, str]]]


@pytest.fixture
def chat_ui(monkeypatch: pytest.MonkeyPatch) -> _ChatUI:
    session = _Session()
    client = _Client(session)
    updates: list[tuple[str, str]] = []
    monkeypatch.setattr(gui, "MountedClient", lambda address, token: client)
    chat = gui._Chat(lambda kind, text: updates.append((kind, text)))
    return chat, session, client, updates


def test_gui_controller_resumes_same_run_after_last_event(
    chat_ui: _ChatUI, tmp_path: Path
) -> None:
    chat, session, client, updates = chat_ui

    async def scenario() -> None:
        await chat.connect(
            "http://127.0.0.1:8080", "test-token", tmp_path, "mock", "ro"
        )
        assert updates[-1] == ("ready", "Папка подключена в /work (ro).")
        await chat.send("Прочитай файл")
        assert updates[-1][0] == "paused"
        await chat.cancel()
        await chat.watch()
        assert updates[-1][0] == "ready"
        await chat.disconnect()

    asyncio.run(scenario())
    assert client.opened == [(tmp_path, "mock", "ro")]
    assert [(prompt, timeout_s) for _, prompt, timeout_s in session.started] == [
        ("Прочитай файл", 180)
    ]
    assert session.cancelled == [session.started[0][0]]
    assert session.after == [0, 1]
    assert [text for kind, text in updates if kind == "chat"] == [
        "Первая часть",
        "Вторая часть",
    ]
    assert "private_test_detail" not in str(updates)
    assert ("log", "Команда завершилась (код 0).") in updates
    assert all("Сбор результатов не подтверждён" not in text for _, text in updates)
    assert updates[-1][0] == "disconnected"
    assert session.closed and client.exited


@pytest.mark.parametrize("partial_write", [False, True])
def test_gui_controller_reports_unconfirmed_cleanup(
    chat_ui: _ChatUI, tmp_path: Path, partial_write: bool
) -> None:
    chat, session, client, updates = chat_ui
    session.close_ok = False
    session.partial_write = partial_write

    async def scenario() -> None:
        await chat.connect(
            "http://127.0.0.1:8080", "test-token", tmp_path, "mock", "rw"
        )
        await chat.disconnect()

    asyncio.run(scenario())
    assert updates[-1][0] == "cleanup_failed"
    assert (("log", gui.PARTIAL_WRITE_WARNING) in updates) is partial_write
    assert session.closed and client.exited


def test_gui_mount_failure_keeps_unconfirmed_cleanup_visible(
    chat_ui: _ChatUI, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chat, session, client, updates = chat_ui
    session.close_ok = False

    async def fail_mount() -> None:
        raise OSError("mount failed")

    monkeypatch.setattr(session, "mount", fail_mount)
    asyncio.run(
        chat.connect("http://127.0.0.1:8080", "test-token", tmp_path, "mock", "rw")
    )
    assert updates[-1][0] == "cleanup_failed"
    assert session.closed and client.exited


def test_gui_controller_checks_same_run_when_earlier_events_are_gone(
    chat_ui: _ChatUI, tmp_path: Path
) -> None:
    chat, session, _, updates = chat_ui
    session.history_gap = True

    async def scenario() -> None:
        await chat.connect(
            "http://127.0.0.1:8080", "test-token", tmp_path, "mock", "rw"
        )
        await chat.send("Прочитай файл")
        await chat.watch()
        assert updates[-1] == ("ready", "Запуск завершён (успех).")
        await chat.disconnect()

    asyncio.run(scenario())
    assert not session.checked
    assert any("Первый доступный номер - 4" in text for _, text in updates)


@pytest.mark.parametrize("history_gap", [False, True], ids=["stream", "status"])
@pytest.mark.parametrize("mode", ["ro", "rw"])
def test_gui_reports_unconfirmed_collection_separately_from_timeout(
    chat_ui: _ChatUI, tmp_path: Path, history_gap: bool, mode: str
) -> None:
    chat, session, _, updates = chat_ui
    session.history_gap = history_gap
    session.result.update(
        execution_status="timeout",
        collection_status="incomplete",
        writers_stopped=False,
        continuation_ready=False,
    )

    async def scenario() -> None:
        await chat.connect(
            "http://127.0.0.1:8080", "test-token", tmp_path, "mock", mode
        )
        await chat.send("Прочитай файл")
        await chat.watch()
        assert updates[-1] == ("disconnected", "Сессия закрылась (истёк таймаут).")
        assert session.closed

    asyncio.run(scenario())
    assert ("log", "Исход запуска - истёк таймаут.") in updates
    warning = "Сбор результатов не подтверждён."
    if mode == "rw":
        warning += " Изменения в рабочей папке могли сохраниться частично."
    warning += " Остановка процессов записи не подтверждена."
    warnings = [
        text
        for kind, text in updates
        if kind == "log" and text.startswith("Сбор результатов")
    ]
    assert warnings == [warning]

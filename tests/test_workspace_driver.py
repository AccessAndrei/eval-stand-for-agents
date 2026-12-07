"""Проверки контракта и аварийных состояний без выдачи FUSE тестам."""

import socket
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from services.workspace_driver import volume_driver as plugin

REF = "a" * 32
OTHER_REF = "b" * 32


def request(
    driver: plugin.WorkspaceDriver, operation: str, **payload: Any
) -> dict[str, Any]:
    return driver.request(f"/VolumeDriver.{operation}", payload)


def create(driver: plugin.WorkspaceDriver, name: str, ref: str, mode: str) -> None:
    request(driver, "Create", Name=name, Opts={"workspace_ref": ref, "mode": mode})


@pytest.fixture
def driver(tmp_path: Path) -> Iterator[plugin.WorkspaceDriver]:
    with closing(sqlite3.connect(tmp_path / "registry.sqlite3")) as database:
        yield plugin.WorkspaceDriver(database, tmp_path / "mounts", tmp_path / "ipc")


class Child:
    def __init__(self, returncode: int | None = None) -> None:
        self.returncode = returncode

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, *, timeout: float) -> int:
        if self.returncode is None:
            raise subprocess.TimeoutExpired("sshfs", timeout)
        return self.returncode

    def kill(self) -> None:
        self.returncode = -9


class StuckChild(Child):
    def kill(self) -> None:
        # После SIGKILL процесс ещё может ждать завершения запроса ядром.
        pass


class Filesystem:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.mounts: dict[Path, Child] = {}
        self.launches: list[list[str]] = []
        self.transports: list[MagicMock] = []
        self.detach_fails = False
        self.detach_child: Child | None = None
        self.probe_hangs = False
        self.probe_count = 0
        monkeypatch.setattr(plugin, "mounted", self.mounts.__contains__)
        monkeypatch.setattr(
            plugin,
            "socket",
            SimpleNamespace(
                AF_UNIX=socket.AF_UNIX,
                SOCK_STREAM=socket.SOCK_STREAM,
                socket=self.open_transport,
            ),
        )
        monkeypatch.setattr(plugin, "_spawn", self.launch)
        monkeypatch.setattr(plugin, "_stop", self.stop)

    def open_transport(self, family: int, kind: int) -> MagicMock:
        assert family == socket.AF_UNIX and kind == socket.SOCK_STREAM
        transport = MagicMock(spec=socket.socket)
        transport.__enter__.return_value = transport
        self.transports.append(transport)
        return transport

    def launch(
        self, command: list[str], *, transport: MagicMock | None = None
    ) -> Child:
        if command[0] == "sshfs":
            assert transport is self.transports[-1]
            transport.setblocking.assert_called_once_with(True)
            self.launches.append(command)
            child = Child()
            self.mounts[Path(command[3])] = child
            return child
        if command[:2] == ["fusermount3", "-u"]:
            if self.detach_child is not None:
                return self.detach_child
            if self.detach_fails:
                return Child()
            self.mounts.pop(Path(command[2])).returncode = 0
            return Child(0)
        assert "os.O_DIRECTORY" in command[2]
        assert Path(command[-1]) in self.mounts
        self.probe_count += 1
        return Child(None if self.probe_hangs else 0)

    def stop(self, child: Child) -> None:
        child.kill()


def test_volume_reference_is_private_unique_and_bound_to_fixed_options(
    driver: plugin.WorkspaceDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(plugin, "mounted", lambda _: False)
    create(driver, "volume-a", REF, "rw")
    create(driver, "volume-a", REF, "rw")
    with pytest.raises(plugin.DriverError, match="workspace_volume_conflict"):
        create(driver, "other", REF, "rw")
    with pytest.raises(plugin.DriverError, match="workspace_volume_conflict"):
        create(driver, "volume-a", REF, "ro")
    with pytest.raises(plugin.DriverError, match="invalid_workspace_options"):
        create(driver, "volume-b", "../escape", "rw")
    with pytest.raises(plugin.DriverError, match="invalid_volume_name"):
        create(driver, "../outside", OTHER_REF, "rw")
    with pytest.raises(plugin.DriverError, match="invalid_workspace_options"):
        request(
            driver,
            "Create",
            Name="volume-b",
            Opts={
                "workspace_ref": OTHER_REF,
                "mode": "rw",
                "IdentityFile": "/some/key",
            },
        )
    report = request(driver, "List")
    assert len(report["Volumes"]) == 1
    assert report["Volumes"][0]["Status"] == {
        "Mounted": False,
        "Ready": False,
        "Mode": "rw",
    }
    assert REF not in repr(report)


def test_mounts_are_distinct_read_only_checked_and_cleanup_is_explicit(
    driver: plugin.WorkspaceDriver, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = Filesystem(monkeypatch)
    create(driver, "volume-a", REF, "ro")
    create(driver, "volume-b", OTHER_REF, "rw")
    mount = request(driver, "Mount", Name="volume-a", ID="container-a")
    assert request(driver, "Mount", Name="volume-a", ID="container-a") == mount
    with pytest.raises(plugin.DriverError, match="workspace_already_claimed"):
        request(driver, "Mount", Name="volume-a", ID="other-container")
    request(driver, "Mount", Name="volume-b", ID="container-b")
    assert len(fs.launches) == 2
    assert fs.probe_count == 2
    for command, transport, name, ref, mode in zip(
        fs.launches,
        fs.transports,
        ("volume-a", "volume-b"),
        (REF, OTHER_REF),
        ("ro", "rw"),
        strict=True,
    ):
        assert command[:3] == ["sshfs", "-f", ":/"]
        assert command[-1].split(",")[0] == mode
        assert "passive" in command[-1].split(",")
        assert "dir_cache=no" in command[-1]
        assert "attr_timeout=0" in command[-1]
        assert "entry_timeout=0" in command[-1]
        assert "noexec" not in command[-1]
        transport.connect.assert_called_once_with(str(tmp_path / "ipc" / f"{ref}.sock"))
        transport.__exit__.assert_called_once()
        assert request(driver, "Get", Name=name)["Volume"]["Status"]["Ready"] is True
    with pytest.raises(plugin.DriverError, match="workspace_volume_in_use"):
        request(driver, "Remove", Name="volume-a")
    fs.detach_fails = True
    with pytest.raises(plugin.DriverError, match="workspace_unmount_failed"):
        request(driver, "Unmount", Name="volume-a", ID="container-a")
    with pytest.raises(plugin.DriverError, match="workspace_mount_lost"):
        request(driver, "Mount", Name="volume-a", ID="container-a")
    with pytest.raises(plugin.DriverError, match="workspace_already_claimed"):
        request(driver, "Unmount", Name="volume-a", ID="container-b")
    fs.detach_fails = False
    request(driver, "Unmount", Name="volume-a", ID="container-a")
    request(driver, "Unmount", Name="volume-a", ID="container-a")
    assert (
        request(driver, "Get", Name="volume-a")["Volume"]["Status"]["Mounted"] is False
    )
    assert request(driver, "Get", Name="volume-b")["Volume"]["Status"]["Ready"] is True
    request(driver, "Remove", Name="volume-a")
    request(driver, "Remove", Name="volume-a")
    assert len(request(driver, "List")["Volumes"]) == 1


def test_ready_workspace_reports_sshfs_exit_once(
    driver: plugin.WorkspaceDriver,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fs = Filesystem(monkeypatch)
    create(driver, "volume-a", REF, "rw")
    request(driver, "Mount", Name="volume-a", ID="container-a")
    [child] = fs.mounts.values()
    child.returncode = 1
    for _ in range(2):
        status = request(driver, "Get", Name="volume-a")["Volume"]["Status"]
        assert status == {"Mounted": True, "Ready": False, "Mode": "rw"}
    assert caplog.messages == [
        "workspace_mount_lost volume=volume-a mounted=True sshfs_exit=1"
    ]


def test_driver_restart_recognizes_old_mount_but_never_reconnects_it(
    driver: plugin.WorkspaceDriver, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = Filesystem(monkeypatch)
    create(driver, "volume-a", REF, "rw")
    request(driver, "Mount", Name="volume-a", ID="previous-owner")
    with closing(sqlite3.connect(tmp_path / "registry.sqlite3")) as database:
        restarted = plugin.WorkspaceDriver(
            database, tmp_path / "mounts", tmp_path / "ipc"
        )
        status = request(restarted, "Get", Name="volume-a")["Volume"]["Status"]
        assert status == {"Mounted": True, "Ready": False, "Mode": "rw"}
        with pytest.raises(plugin.DriverError, match="workspace_mount_lost"):
            request(restarted, "Mount", Name="volume-a", ID="previous-owner")
        with pytest.raises(plugin.DriverError, match="workspace_already_claimed"):
            request(restarted, "Mount", Name="volume-a", ID="new-owner")
        assert len(fs.launches) == 1
        request(restarted, "Unmount", Name="volume-a", ID="previous-owner")
        request(restarted, "Remove", Name="volume-a")
    assert request(driver, "List") == {"Volumes": []}


@pytest.mark.parametrize("spawn_error", [False, True])
def test_failed_sshfs_keeps_claim_until_explicit_cleanup(
    driver: plugin.WorkspaceDriver, monkeypatch: pytest.MonkeyPatch, spawn_error: bool
) -> None:
    fs = Filesystem(monkeypatch)

    def fail(_command: list[str], *, transport: MagicMock) -> Child:
        assert transport is fs.transports[-1]
        if spawn_error:
            raise OSError("sshfs failed to start")
        return Child(1)

    monkeypatch.setattr(plugin, "_spawn", fail)
    create(driver, "volume-a", REF, "ro")
    code = (
        "workspace_sshfs_start_failed"
        if spawn_error
        else "workspace_sshfs_connect_failed"
    )
    with pytest.raises(plugin.DriverError, match=code):
        request(driver, "Mount", Name="volume-a", ID="container-a")
    with pytest.raises(plugin.DriverError, match="workspace_mount_lost"):
        request(driver, "Mount", Name="volume-a", ID="container-a")
    assert len(fs.transports) == 1
    fs.transports[0].__exit__.assert_called_once()
    assert not fs.mounts
    request(driver, "Remove", Name="volume-a")
    assert request(driver, "List") == {"Volumes": []}


def test_child_uses_connected_socket_for_both_standard_streams() -> None:
    child_socket, peer = socket.socketpair()
    with peer:
        peer.settimeout(3)
        with child_socket:
            child = plugin._spawn(
                [
                    sys.executable,
                    "-c",
                    "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read(4))",
                ],
                transport=child_socket,
            )
        try:
            peer.sendall(b"sftp")
            assert child.wait(timeout=3) == 0
            assert peer.recv(4) == b"sftp"
        finally:
            plugin._stop(child)


def test_kernel_mount_without_working_sftp_never_becomes_ready(
    driver: plugin.WorkspaceDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = Filesystem(monkeypatch)
    fs.probe_hangs = True
    create(driver, "volume-a", REF, "rw")
    with pytest.raises(plugin.DriverError, match="workspace_mount_timeout"):
        request(driver, "Mount", Name="volume-a", ID="container-a")
    assert fs.probe_count == 1
    assert request(driver, "Get", Name="volume-a")["Volume"]["Status"] == {
        "Mounted": False,
        "Ready": False,
        "Mode": "rw",
    }
    assert not fs.mounts
    with pytest.raises(plugin.DriverError, match="workspace_mount_lost"):
        request(driver, "Mount", Name="volume-a", ID="container-a")
    assert len(fs.launches) == 1


def test_remove_waits_for_unmount_helper_even_when_kernel_mount_disappears(
    driver: plugin.WorkspaceDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = Filesystem(monkeypatch)
    fs.detach_child = StuckChild()
    create(driver, "volume-a", REF, "rw")
    mount = request(driver, "Mount", Name="volume-a", ID="container-a")
    with pytest.raises(plugin.DriverError, match="workspace_unmount_failed"):
        request(driver, "Unmount", Name="volume-a", ID="container-a")
    fs.mounts.pop(Path(mount["Mountpoint"])).returncode = 0
    with pytest.raises(plugin.DriverError, match="workspace_volume_in_use"):
        request(driver, "Remove", Name="volume-a")
    fs.detach_child.returncode = -9
    request(driver, "Remove", Name="volume-a")
    assert request(driver, "List") == {"Volumes": []}

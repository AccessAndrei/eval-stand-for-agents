import base64
import json
import signal
import stat
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import parse_qs

import pytest

from scripts import siwc_refresh as host

NOW = 2_000_000_000
APP_ID = "oaiapp_fixture_only"
SCOPE = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
STAND_CONFIG = b'# Original .env\r\nMODEL_API_KEY="fixture-old-key" # comment\r\n'


def timestamp(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def token(expires: int, subject: str = "fixture-user") -> str:
    claims = {
        "iss": host.ISSUER,
        "aud": host.RESOURCE,
        "client_id": APP_ID,
        "sub": subject,
        "exp": expires,
    }
    return jwt_fixture(claims)


def jwt_fixture(claims: dict[str, object]) -> str:
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"fixture.{encoded}.fixture"


def prepare(root: Path) -> tuple[Path, Path, host.Grant]:
    private = root / ".auth"
    private.mkdir(mode=0o700)
    original = {
        "access_token": token(NOW + 360),
        "refresh_token": "fixture-grant-first",
        "id_token": "fixture-id-first",
        "subject": "fixture-user",
        "client_id": APP_ID,
        "host_id": "urn:uuid:02324f8b-24d2-479f-aa0b-a8c918f9d905",
        "expires_at": str(NOW + 360),
        "scope": SCOPE,
        "earliest_refresh_at": NOW,
    }
    record = base64.urlsafe_b64encode(json.dumps(original).encode())
    env = root / ".env"
    env.write_bytes(STAND_CONFIG + host.KEY + b"=" + record + b" # keep\r\n")
    env.chmod(0o600)
    return env, private, host.Grant(**original)


def fresh_response(*, subject: str = "fixture-user") -> dict[str, object]:
    return {
        "access_token": token(NOW + 3600, subject),
        "refresh_token": "fixture-grant-next",
        "token_type": "Bearer",
        "expires_in": 3600,
        "earliest_refresh_at": NOW + 3240,
    }


def test_publish_before_earliest_then_rotate_and_preserve_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, private, old = prepare(tmp_path)
    original = env.read_bytes()
    access = private / "siwc" / "access" / "access_token"
    updated_env_suffix = b"OTHER='literal # $unrelated'\r\n"

    def provider(grant: host.Grant) -> dict[str, object]:
        assert grant == old
        # A concurrent editor modified unrelated bytes while the POST was in flight.
        env.write_bytes(original + updated_env_suffix)
        return fresh_response()

    exchange = Mock(side_effect=provider)
    monkeypatch.setattr(host, "exchange", exchange)

    with host.locked(private):
        assert host.cycle(tmp_path, private, NOW - 1) == NOW
        assert env.read_bytes() == original
        assert access.read_text() == old.access_token
        exchange.assert_not_called()

        assert host.cycle(tmp_path, private, NOW) == NOW + 3240

    exchange.assert_called_once_with(old)
    current, data, start, end = host.read_grant(env)
    assert data[:start] == STAND_CONFIG + host.KEY + b"="
    assert data[end:] == b" # keep\r\n" + updated_env_suffix
    assert current.subject == old.subject
    assert current.client_id == old.client_id
    assert current.host_id == old.host_id
    assert current.id_token == old.id_token
    assert current.scope == old.scope
    assert current.expires_at == str(NOW + 3600)
    assert current.earliest_refresh_at == NOW + 3240
    assert current.refresh_token == "fixture-grant-next"
    assert access.read_text() == current.access_token == token(NOW + 3600)
    assert stat.S_IMODE(env.stat().st_mode) == 0o600
    assert stat.S_IMODE(access.stat().st_mode) == 0o644
    assert list(access.parent.iterdir()) == [access]


def test_writer_excludes_another_process_open(tmp_path: Path) -> None:
    _, private, _ = prepare(tmp_path)
    with host.locked(private):
        with (
            pytest.raises(host.RefreshError, match="уже запущен"),
            host.locked(private),
        ):
            pytest.fail("A second writer acquired the lock.")


def test_wrong_subject_cannot_replace_or_publish_grant(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env, private, _ = prepare(tmp_path)
    original = env.read_bytes()
    monkeypatch.setattr(
        host, "exchange", Mock(return_value=fresh_response(subject="other-user"))
    )
    with pytest.raises(host.RefreshError, match="другому|субъекту"):
        host.cycle(tmp_path, private, NOW)
    assert env.read_bytes() == original
    assert not (private / "siwc").exists()


def test_oauth_exchange_has_one_fixed_origin_no_extra_scopes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, _, grant = prepare(tmp_path)
    response = Mock(status=200)
    response.read.return_value = json.dumps(fresh_response()).encode()
    connection = Mock()
    connection.getresponse.return_value = response
    connect = Mock(return_value=connection)
    monkeypatch.setattr(host, "HTTPSConnection", connect)

    assert host.exchange(grant) == fresh_response()
    connect.assert_called_once()
    assert connect.call_args.args == ("auth.openai.com",)
    assert connect.call_args.kwargs["port"] == 443
    assert connect.call_args.kwargs["context"].check_hostname
    assert connect.call_args.kwargs["context"].keylog_filename is None
    connection.request.assert_called_once()
    assert connection.request.call_args.args == ("POST", "/api/accounts/oauth/token")
    assert parse_qs(connection.request.call_args.kwargs["body"]) == {
        "grant_type": ["refresh_token"],
        "client_id": [APP_ID],
        "refresh_token": ["fixture-grant-first"],
        "resource": ["https://api.openai.com/v1"],
    }
    connection.close.assert_called_once()


def test_multiline_value_is_not_a_credential_assignment(tmp_path: Path) -> None:
    env, _, grant = prepare(tmp_path)
    original = env.read_bytes()
    quoted = b"OTHER='multiline\r\n" + host.KEY + b"=fake-padding\r\n'\r\n"
    env.write_bytes(quoted + original)
    assert host.read_grant(env)[0] == grant

    env.write_bytes(quoted)
    with pytest.raises(host.RefreshError, match="ровно одна"):
        host.read_grant(env)


def test_late_dotenv_edit_is_detected_before_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, private, _ = prepare(tmp_path)
    original = env.read_bytes()
    edited = original + b"ANOTHER_EDIT=kept\r\n"
    original_fsync = host.os.fsync

    def change_file_after_fsync(descriptor: int) -> None:
        original_fsync(descriptor)
        env.write_bytes(edited)

    monkeypatch.setattr(host, "exchange", Mock(return_value=fresh_response()))
    monkeypatch.setattr(host.os, "fsync", change_file_after_fsync)
    with pytest.raises(host.RefreshError, match="изменился перед сохранением"):
        host.cycle(tmp_path, private, NOW)
    assert env.read_bytes() == edited
    assert list(private.iterdir()) == []


def test_help_and_unknown_arguments_do_not_load_auth_state(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lock = Mock(side_effect=AssertionError("must not touch auth state"))
    monkeypatch.setattr(host, "locked", lock)

    assert host.main(["--help"]) == 0
    assert "python -m scripts.siwc_refresh" in capsys.readouterr().out
    assert host.main(["opaque-fixture"]) == 2
    assert "opaque-fixture" not in capsys.readouterr().err
    lock.assert_not_called()


def test_sigint_during_rotation_preserves_new_grant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, private, _ = prepare(tmp_path)

    def interrupted_response(grant: host.Grant) -> dict[str, object]:
        signal.raise_signal(signal.SIGINT)
        return fresh_response()

    monkeypatch.setattr(host, "exchange", interrupted_response)
    with pytest.raises(KeyboardInterrupt):
        host.cycle(tmp_path, private, NOW)
    assert host.read_grant(env)[0].refresh_token == "fixture-grant-next"
    assert not (private / "siwc").exists()


@pytest.mark.parametrize("invalid", [True, timestamp(NOW)])
def test_environment_requires_epoch_integer_for_earliest(
    tmp_path: Path, invalid: bool | str
) -> None:
    env, _, _ = prepare(tmp_path)
    _, original, start, end = host.read_grant(env)
    record = json.loads(base64.urlsafe_b64decode(original[start:end]))
    record["earliest_refresh_at"] = invalid
    updated = base64.urlsafe_b64encode(json.dumps(record).encode())
    env.write_bytes(original[:start] + updated + original[end:])
    with pytest.raises(host.RefreshError, match="Некорректные поля"):
        host.read_grant(env)


@pytest.mark.parametrize("invalid", [True, timestamp(NOW + 3240)])
def test_provider_requires_epoch_integer_for_earliest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, invalid: bool | str
) -> None:
    env, private, _ = prepare(tmp_path)
    original = env.read_bytes()
    answer = {**fresh_response(), "earliest_refresh_at": invalid}
    monkeypatch.setattr(host, "exchange", Mock(return_value=answer))
    with pytest.raises(host.RefreshError, match="не подтверждает ротацию"):
        host.cycle(tmp_path, private, NOW)
    assert env.read_bytes() == original


@pytest.mark.parametrize("audience", [APP_ID, [APP_ID]])
def test_refresh_validates_real_id_token_audience_shape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, audience: str | list[str]
) -> None:
    env, private, _ = prepare(tmp_path)
    identity = jwt_fixture({"iss": host.ISSUER, "aud": audience, "sub": "fixture-user"})
    reply = {**fresh_response(), "id_token": identity}
    monkeypatch.setattr(host, "exchange", Mock(return_value=reply))
    host.cycle(tmp_path, private, NOW)
    assert host.read_grant(env)[0].id_token == identity


def test_refresh_does_not_accept_other_id_token_audiences(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env, private, _ = prepare(tmp_path)
    original = env.read_bytes()
    identity = jwt_fixture(
        {"iss": host.ISSUER, "aud": [APP_ID, "another-app"], "sub": "fixture-user"}
    )
    reply = {**fresh_response(), "id_token": identity}
    monkeypatch.setattr(host, "exchange", Mock(return_value=reply))
    with pytest.raises(host.RefreshError, match="ID-токен"):
        host.cycle(tmp_path, private, NOW)
    assert env.read_bytes() == original

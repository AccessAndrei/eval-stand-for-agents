"""Обновление доступа SIWC в одном процессе на хосте."""

import base64
import fcntl
import json
import logging
import os
import re
import signal
import ssl
import stat
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, fields, replace
from datetime import datetime
from http.client import HTTPException, HTTPSConnection
from pathlib import Path
from typing import Iterator
from urllib.parse import urlencode

from services.common.storage import sync_directory

ISSUER = "https://auth.openai.com"
RESOURCE = "https://api.openai.com/v1"
KEY = b"SIWC_REFRESH_CREDENTIAL"
ASSIGNMENT = re.compile(
    rb"^[ \t]*(?:export[ \t]+)?([A-Za-z_][A-Za-z0-9_]*)[ \t]*[=:][ \t]*([^\r\n]*)"
)
VALUE = re.compile(rb"[ \t]*([A-Za-z0-9_-]+={0,2})(?:[ \t]+#[^\r\n]*)?[ \t]*")
MAX_FILE = 256 * 1024
LOGGER = logging.getLogger(__name__)


class RefreshError(RuntimeError):
    """Безопасное описание сбоя без содержимого credentials."""


@dataclass(frozen=True, repr=False)
class Grant:
    access_token: str
    refresh_token: str
    id_token: str
    subject: str
    client_id: str
    host_id: str
    expires_at: str
    scope: str
    earliest_refresh_at: int

    def refresh_time(self) -> int:
        if not 0 < self.earliest_refresh_at < int(self.expires_at):
            raise RefreshError("Некорректное окно обновления SIWC")
        return self.earliest_refresh_at


def require_dir(path: Path, mode: int) -> None:
    try:
        path.mkdir(mode=mode)
    except FileExistsError:
        pass
    else:
        path.chmod(mode)
    info = path.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != mode
    ):
        raise RefreshError("Некорректные права каталога SIWC")


@contextmanager
def locked(private: Path) -> Iterator[None]:
    require_dir(private, 0o700)
    descriptor = os.open(private, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RefreshError("Процесс обновления SIWC уже запущен") from None
        yield
    finally:
        os.close(descriptor)


def atomic_write(
    path: Path,
    data: bytes,
    mode: int,
    staging: Path,
    previous: bytes | None = None,
) -> None:
    with tempfile.NamedTemporaryFile(dir=staging, prefix=".siwc-", delete=False) as out:
        temporary = Path(out.name)
        try:
            out.write(data)
            out.flush()
            os.fchmod(out.fileno(), mode)
            os.fsync(out.fileno())
            if previous is not None and read_env(path) != previous:
                raise RefreshError("Файл .env изменился перед сохранением SIWC")
            os.replace(temporary, path)
            sync_directory(path.parent)
            if path.parent != staging:
                sync_directory(staging)
        finally:
            temporary.unlink(missing_ok=True)


def decode_object(raw: bytes) -> dict[str, object]:
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        raise RefreshError("Некорректный JSON SIWC") from None
    if not isinstance(value, dict):
        raise RefreshError("Некорректный JSON SIWC")
    return value


def jwt_claims(token: str) -> dict[str, object]:
    # The initial grant was verified during sign-in. Refreshed credentials come
    # directly from the fixed TLS issuer. Claims enforce that grant's binding.
    parts = token.split(".")
    if len(parts) != 3 or not all(parts):
        raise RefreshError("Некорректный JWT SIWC")
    try:
        encoded = parts[1].encode("ascii")
        raw = base64.b64decode(
            encoded + b"=" * (-len(encoded) % 4), altchars=b"-_", validate=True
        )
    except ValueError:
        raise RefreshError("Некорректный JWT SIWC") from None
    return decode_object(raw)


def require_text(value: object) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 16_384
        or not all(33 <= ord(character) <= 126 for character in value)
    ):
        raise RefreshError("Некорректные поля токена SIWC")
    return value


def has_audience(value: object, expected: str) -> bool:
    return value == expected or value == [expected]


def token_expiry(token: str, grant: Grant) -> int:
    claims = jwt_claims(require_text(token))
    expiry = claims.get("exp")
    if (
        claims.get("iss") != ISSUER
        or not has_audience(claims.get("aud"), RESOURCE)
        or claims.get("client_id") != grant.client_id
        or claims.get("sub") != grant.subject
        or type(expiry) is not int
    ):
        raise RefreshError("Токен SIWC отличается по провайдеру, клиенту или субъекту")
    return expiry


def read_env(path: Path) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(source.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise RefreshError(
                "Файл .env должен принадлежать пользователю и иметь 0600"
            )
        original = source.read(MAX_FILE + 1)
    if len(original) > MAX_FILE:
        raise RefreshError("Превышен размер файла .env")
    return original


def closes_quote(fragment: bytes, quote: int) -> bool:
    escaped = False
    for character in fragment:
        if escaped:
            escaped = False
        elif character == ord("\\"):
            escaped = True
        elif character == quote:
            return True
    return False


def credential_span(original: bytes) -> tuple[int, int]:
    spans = []
    offset = 0
    quote = None
    for line in original.splitlines(keepends=True):
        if quote is not None:
            if closes_quote(line, quote):
                quote = None
        elif assignment := ASSIGNMENT.fullmatch(line.rstrip(b"\r\n")):
            name, value = assignment.groups()
            if name == KEY:
                token = VALUE.fullmatch(value)
                if token is None:
                    raise RefreshError("Некорректная запись SIWC_REFRESH_CREDENTIAL")
                start = offset + assignment.start(2)
                spans.append((start + token.start(1), start + token.end(1)))
            elif value[:1] in (b"'", b'"') and not closes_quote(value[1:], value[0]):
                quote = value[0]
        offset += len(line)
    if len(spans) != 1:
        raise RefreshError("В .env требуется ровно одна запись SIWC_REFRESH_CREDENTIAL")
    return spans[0]


def read_grant(path: Path) -> tuple[Grant, bytes, int, int]:
    original = read_env(path)
    start, end = credential_span(original)
    try:
        data = decode_object(
            base64.b64decode(original[start:end], altchars=b"-_", validate=True)
        )
    except ValueError:
        raise RefreshError("Некорректная запись SIWC_REFRESH_CREDENTIAL") from None
    if (
        data.keys() != {field.name for field in fields(Grant)}
        or type(data["earliest_refresh_at"]) is not int
        or not all(
            isinstance(part, str) and part
            for name, part in data.items()
            if name != "earliest_refresh_at"
        )
    ):
        raise RefreshError("Некорректные поля записи SIWC")
    grant = Grant(**data)
    if (
        not grant.client_id.startswith("oaiapp_")
        or not grant.host_id.startswith("urn:uuid:")
        or str(token_expiry(grant.access_token, grant)) != grant.expires_at
    ):
        raise RefreshError("Некорректные метаданные записи SIWC")
    return grant, original, start, end


def exchange(grant: Grant) -> dict[str, object]:
    body = urlencode(
        {
            "grant_type": "refresh_token",
            "client_id": require_text(grant.client_id),
            "refresh_token": require_text(grant.refresh_token),
            "resource": RESOURCE,
        }
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    # HTTPSConnection uses the specified origin, without redirects or proxy env.
    with closing(
        HTTPSConnection("auth.openai.com", port=443, context=context, timeout=30)
    ) as connection:
        connection.request(
            "POST",
            "/api/accounts/oauth/token",
            body=body,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
        )
        response = connection.getresponse()
        if response.status != 200:
            raise RefreshError(f"Обновление SIWC получило HTTP {response.status}")
        raw = response.read(MAX_FILE + 1)
    if len(raw) > MAX_FILE:
        raise RefreshError("Превышен размер ответа SIWC")
    return decode_object(raw)


def refresh(grant: Grant) -> Grant:
    answer = exchange(grant)
    access = require_text(answer.get("access_token"))
    refresh_token = require_text(answer.get("refresh_token"))
    token_type = answer.get("token_type")
    duration = answer.get("expires_in")
    earliest = answer.get("earliest_refresh_at")
    scope = answer.get("scope", grant.scope)
    if (
        access == grant.access_token
        or refresh_token == grant.refresh_token
        or not isinstance(token_type, str)
        or token_type.lower() != "bearer"
        or type(duration) is not int
        or duration <= 0
        or type(earliest) is not int
        or not isinstance(scope, str)
        or set(scope.split()) != set(grant.scope.split())
    ):
        raise RefreshError("Ответ SIWC не подтверждает ротацию прежнего разрешения")
    id_token = answer.get("id_token", grant.id_token)
    if "id_token" in answer:
        identity = jwt_claims(require_text(id_token))
        if (
            identity.get("iss") != ISSUER
            or identity.get("sub") != grant.subject
            or not has_audience(identity.get("aud"), grant.client_id)
        ):
            raise RefreshError("ID-токен SIWC относится к другому разрешению")
    expiry = token_expiry(access, grant)
    updated = replace(
        grant,
        access_token=access,
        refresh_token=refresh_token,
        id_token=id_token,
        expires_at=str(expiry),
        scope=scope,
        earliest_refresh_at=earliest,
    )
    if expiry <= int(grant.expires_at) or updated.refresh_time() <= time.time():
        raise RefreshError("Провайдер не продлил окно обновления SIWC")
    return updated


def cycle(root: Path, private: Path, now: float) -> float:
    env_path = root / ".env"
    grant, _, _, _ = read_grant(env_path)
    scheduled = grant.refresh_time()
    if now >= scheduled:
        # Complete the local commit if Ctrl+C arrives after remote rotation.
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM})
        try:
            updated = refresh(grant)
            current, source, start, end = read_grant(env_path)
            if current != grant:
                raise RefreshError("Запись SIWC изменилась во время обновления")
            value = base64.urlsafe_b64encode(
                json.dumps(
                    asdict(updated), separators=(",", ":"), ensure_ascii=False
                ).encode()
            )
            atomic_write(
                env_path,
                source[:start] + value + source[end:],
                0o600,
                private,
                previous=source,
            )
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        grant = updated
        scheduled = grant.refresh_time()
    if int(grant.expires_at) <= now:
        raise RefreshError("Срок действия опубликованного доступа SIWC истёк")
    require_dir(private / "siwc", 0o700)
    directory = private / "siwc" / "access"
    require_dir(directory, 0o755)
    atomic_write(
        directory / "access_token", grant.access_token.encode(), 0o644, private
    )
    return scheduled


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    arguments = sys.argv[1:] if argv is None else argv
    if arguments:
        usage = "Использование: python -m scripts.siwc_refresh"
        if arguments in (["-h"], ["--help"]):
            print(usage)
            return 0
        LOGGER.error("%s", usage)
        return 2
    root = Path(__file__).resolve().parents[1]
    private = root / ".auth"
    try:
        with locked(private):
            while True:
                scheduled = cycle(root, private, time.time())
                LOGGER.info(
                    "Доступ SIWC опубликован. Следующее обновление в %s",
                    datetime.fromtimestamp(scheduled).astimezone().isoformat(),
                )
                time.sleep(max(0, scheduled - time.time()))
    except KeyboardInterrupt:
        return 0
    except RefreshError as error:
        LOGGER.error("%s", error)
    except (OSError, HTTPException):
        LOGGER.error("Ошибка файла или HTTPS-соединения при обновлении SIWC")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

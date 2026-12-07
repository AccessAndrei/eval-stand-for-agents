"""Получение полномочия для запроса к провайдеру."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from services.llm_proxy.profiles import Profile


class ProviderAuthError(RuntimeError):
    """Безопасный код ошибки без значения полномочия."""


def provider_credential(profile: Profile, environ: Mapping[str, str]) -> str | None:
    if profile.auth == "none":
        return None
    if profile.auth == "siwc":
        file = environ.get("SIWC_TOKEN_FILE")
        if not file:
            raise ProviderAuthError("siwc_access_token_missing")
        try:
            with Path(file).open("rb") as source:
                token = source.read(16_386).decode("ascii").removesuffix("\n")
        except (OSError, UnicodeError) as error:
            raise ProviderAuthError("invalid_siwc_access_token") from error
        if not _valid_bearer(token):
            raise ProviderAuthError("invalid_siwc_access_token")
        return token
    name = profile.api_key_env
    if not isinstance(name, str) or not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]{0,127}", name
    ):
        raise ProviderAuthError("invalid_api_key_env")
    key = environ.get(name, "")
    if not key:
        raise ProviderAuthError("api_key_missing")
    if not _valid_bearer(key):
        raise ProviderAuthError("invalid_api_key")
    return key


def _valid_bearer(value: str) -> bool:
    return 0 < len(value) <= 16_384 and all(33 <= ord(c) <= 126 for c in value)

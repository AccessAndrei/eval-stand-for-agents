"""Проверка ключа API для запроса к провайдеру."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from services.llm_proxy.profiles import Profile


class ProviderAuthError(RuntimeError):
    """Безопасный код ошибки без значения API-ключа."""


def api_key(profile: Profile, environ: Mapping[str, str]) -> str | None:
    if profile.auth == "none":
        return None
    name = profile.api_key_env
    if not isinstance(name, str) or not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]{0,127}", name
    ):
        raise ProviderAuthError("invalid_api_key_env")
    key = environ.get(name, "")
    if not key:
        raise ProviderAuthError("api_key_missing")
    if len(key) > 16_384 or any(not 33 <= ord(c) <= 126 for c in key):
        raise ProviderAuthError("invalid_api_key")
    return key

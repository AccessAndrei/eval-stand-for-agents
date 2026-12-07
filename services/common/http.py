"""HTTP-граница: токен обязателен, диагностические тела не раскрывают запрос."""

import asyncio
import secrets
from collections.abc import Awaitable, Callable
from typing import Any

from aiohttp import web

from contracts import ContractError

REQUEST_BODY_TIMEOUT = 10
_HTTP_ERROR_CODES = {
    400: "invalid_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    408: "request_body_timeout",
    413: "request_too_large",
    415: "unsupported_media_type",
    502: "upstream_unavailable",
    503: "service_unavailable",
    507: "storage_budget_exceeded",
}


def valid_bearer(supplied: str, token: str) -> bool:
    if not token:
        return False
    try:
        return secrets.compare_digest(
            supplied.encode("utf-8"), ("Bearer " + token).encode("utf-8")
        )
    except UnicodeError:
        return False


async def read_json(request: web.Request) -> Any:
    try:
        async with asyncio.timeout(REQUEST_BODY_TIMEOUT):
            return await request.json()
    except TimeoutError:
        raise web.HTTPRequestTimeout() from None
    except LookupError as error:
        raise ContractError("Неизвестная кодировка JSON") from error


def authenticated(token: str, *, version: str | None = None) -> Callable:
    if not token or len(token) < 24:
        raise ValueError("Требуется отдельный токен длиной не менее 24 символов")

    @web.middleware
    async def middleware(
        request: web.Request,
        handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
    ) -> web.StreamResponse:
        try:
            supplied = request.headers.get("Authorization", "")
            if not valid_bearer(supplied, token):
                raise web.HTTPUnauthorized()
            return await handler(request)
        except ContractError:
            body = {"error": "invalid_request"}
            if version is not None:
                body["version"] = version
            return web.json_response(body, status=400)
        except (KeyError, ValueError, RecursionError) as error:
            if version is not None:
                return web.json_response(
                    {"version": version, "error": "invalid_request"}, status=400
                )
            raise web.HTTPBadRequest(text="Некорректный запрос") from error
        except web.HTTPError as error:
            if version is None:
                raise
            headers = error.headers.copy()
            headers.pop("Content-Type", None)
            headers.pop("Content-Length", None)
            return web.json_response(
                {
                    "version": version,
                    "error": _HTTP_ERROR_CODES.get(error.status, "request_failed"),
                },
                status=error.status,
                headers=headers,
            )

    return middleware

"""Зависимости и учёт ошибок запуска в смонтированной сессии."""

import asyncio

from aiohttp import ClientError

from contracts.validation import provider_token_limit
from services.common.storage import StorageBudgetExceeded
from services.gateway.clients import Client, RemoteError
from services.gateway.session_trace import SessionTrace
from services.gateway.store import RunStore

IO_ERRORS = (
    StorageBudgetExceeded,
    OSError,
    ValueError,
    KeyError,
    TypeError,
    ClientError,
    RemoteError,
    asyncio.TimeoutError,
)


class Runtime:
    def __init__(
        self,
        store: RunStore,
        manager: Client,
        harness: Client,
        proxy: Client,
        project_id: str,
        provenance: dict,
    ) -> None:
        self.store, self.manager, self.harness, self.proxy = (
            store,
            manager,
            harness,
            proxy,
        )
        self.project_id = project_id
        self.provenance = provenance
        self.trace = SessionTrace(store.disk)

    @staticmethod
    def error(result: dict, stage: str, code: str) -> None:
        result["errors"].append({"stage": stage, "code": code, "message": code})

    @staticmethod
    def unknown_tokens(snapshot: dict, reason: str) -> dict:
        mode = snapshot["budget_mode"]
        output = snapshot["output_limit"]
        limit = provider_token_limit(snapshot)
        return {
            "limit": limit,
            "mode": mode,
            "output_limit": output,
            "over_target": None,
            "actual": None,
            "unknown_reason": reason,
            "reserved": (output or 0) if mode == "observed_usage" else limit,
            "input": None,
            "output": None,
            "cached": None,
        }

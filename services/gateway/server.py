"""Авторизованный вход в серверную среду оценки агентов."""

import json
import os
from collections.abc import AsyncIterator, Mapping
from pathlib import Path

import aiohttp
from aiohttp import web

from contracts.mounted import VERSION
from contracts.tool_evidence import CommandEvidenceRule, load_command_evidence_rules
from services.common.http import authenticated
from services.gateway.clients import Client
from services.gateway.mounted_runs import MountedRuns
from services.gateway.runtime import Runtime
from services.gateway.sessions import MountedSessions, session_errors
from services.gateway.store import RunStore


def create_app(
    runtime: Runtime,
    token: str,
    *,
    mounted: MountedSessions,
    outbound_clients: tuple[Client, ...] = (),
    command_evidence_rules: Mapping[str, CommandEvidenceRule] | None = None,
) -> web.Application:
    app = web.Application(
        middlewares=[authenticated(token, version=VERSION), session_errors],
        client_max_size=2_500_000,
    )
    runs = MountedRuns(runtime, mounted, command_evidence_rules=command_evidence_rules)

    async def health(request: web.Request) -> web.Response:
        return web.json_response(
            {"version": VERSION, "ready": True, "busy": bool(runs.active)}
        )

    async def lifecycle(application: web.Application) -> AsyncIterator[None]:
        async with aiohttp.ClientSession(
            cookie_jar=aiohttp.DummyCookieJar(), trust_env=False
        ) as session:
            for client in outbound_clients:
                client.session = session
            runtime.trace.prune_orphans(mounted.root, runs.root)
            await runs.recover(application)
            yield

    app.router.add_get("/health", health)
    app.add_routes(mounted.routes(runs))
    app.add_routes(runs.routes())
    app.cleanup_ctx.append(lifecycle)
    app.on_shutdown.append(runs.shutdown)
    return app


def main() -> None:
    rules_path = os.environ.get("TOOL_EVIDENCE_RULES_PATH")
    rules = (
        load_command_evidence_rules(Path(rules_path))
        if rules_path is not None
        else None
    )
    project = os.environ["PROJECT_ID"]
    store = RunStore(
        Path(os.environ.get("GATEWAY_STATE", "/state")),
        int(os.environ.get("STATE_LIMIT_BYTES", "1000000000")),
    )
    provenance = json.loads(Path(os.environ["PROVENANCE_FILE"]).read_text())
    runtime = Runtime(
        store,
        Client(os.environ["MANAGER_URL"], os.environ["MANAGER_TOKEN"], project),
        Client(os.environ["HARNESS_URL"], os.environ["HARNESS_TOKEN"], project),
        Client(os.environ["PROXY_URL"], os.environ["PROXY_TOKEN"], project),
        project,
        provenance,
    )
    broker = Client(os.environ["BROKER_URL"], os.environ["BROKER_TOKEN"], project)
    mounted = MountedSessions(
        runtime,
        broker,
        int(os.environ.get("WORKSPACE_SSH_PORT", "2222")),
    )
    web.run_app(
        create_app(
            runtime,
            os.environ["CLIENT_TOKEN"],
            mounted=mounted,
            outbound_clients=(runtime.manager, runtime.harness, runtime.proxy, broker),
            command_evidence_rules=rules,
        ),
        port=8080,
        access_log=None,
    )


if __name__ == "__main__":
    main()

"""Авторизованный вход в серверную среду оценки агентов."""

import json
import os
from pathlib import Path

from aiohttp import web

from services.common.http import authenticated
from services.gateway.clients import Client
from services.gateway.mounted_runs import MountedRuns
from services.gateway.runtime import Runtime
from services.gateway.sessions import MountedSessions, session_errors
from services.gateway.store import RunStore


def create_app(
    runtime: Runtime, token: str, *, mounted: MountedSessions
) -> web.Application:
    app = web.Application(
        middlewares=[authenticated(token), session_errors], client_max_size=2_500_000
    )
    runs = MountedRuns(runtime, mounted)

    async def health(request: web.Request) -> web.Response:
        return web.json_response({"ready": True, "busy": bool(runs.active)})

    async def prune_trace_reserves(_: web.Application) -> None:
        runtime.trace.prune_orphans(mounted.root, runs.root)

    app.router.add_get("/health", health)
    app.add_routes(mounted.routes(runs))
    app.add_routes(runs.routes())
    app.on_startup.append(prune_trace_reserves)
    app.on_startup.append(runs.recover)
    app.on_shutdown.append(runs.shutdown)
    return app


def main() -> None:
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
    mounted = MountedSessions(
        runtime,
        Client(os.environ["BROKER_URL"], os.environ["BROKER_TOKEN"], project),
        int(os.environ.get("WORKSPACE_SSH_PORT", "2222")),
    )
    web.run_app(
        create_app(runtime, os.environ["CLIENT_TOKEN"], mounted=mounted),
        port=8080,
        access_log=None,
    )


if __name__ == "__main__":
    main()

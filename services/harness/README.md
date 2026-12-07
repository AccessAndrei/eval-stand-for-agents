# harness

Сервис ведёт агентный цикл и хранит рабочий контекст сессии в tmpfs. Codex
0.159.3 запускает `app-server` на каждый turn. Он отправляет запросы в LLM
Proxy, а файловые и командные операции в `/work` выполняет через `CONNECT`
к Sandbox Manager.
[Агентный цикл и версия](../../docs/harness.md) ·
[ADR харнесса](../../docs/adr/0001-codex-python.md) ·
[ADR транспорта](../../docs/adr/0003-stdio-transport.md)

Внутренний HTTP на `8083` с Bearer-токеном `HARNESS_TOKEN`.

- `GET /health` сообщает готовность и наличие свободного слота.
- `POST /v1/runs` запускает turn.
- `GET /v1/sessions/{session_id}/runs/{run_id}` возвращает статус запуска.
- `POST /v1/sessions/{session_id}/runs/{run_id}/cancel` запрашивает отмену.
- `DELETE /v1/sessions/{session_id}` удаляет временный контекст после остановки turn.

[Исходники](server.py) · [Dockerfile](../../docker/Dockerfile.services)

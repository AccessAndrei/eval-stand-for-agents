# harness

Python-адаптер Codex 0.159.3 запускает `app-server` на каждый turn и
возобновляет контекст по `thread_id` в `CODEX_HOME` сессии. Диспетчеризация
инструментов остаётся в Codex. Команды и файловые операции идут через
CONNECT менеджера к exec-server в сандбоксе. [Агентный цикл](../../docs/harness.md) ·
[ADR транспорта](../../docs/adr/0003-stdio-transport.md)

Внутренний HTTP на 8083 с Bearer-токеном `HARNESS_TOKEN`. `POST /v1/runs`
запускает turn, `GET /v1/sessions/{session_id}/runs/{run_id}` отдаёт статус,
`POST` на том же пути с суффиксом `/cancel` отменяет turn. `DELETE /v1/sessions/{session_id}`
освобождает временный контекст. `GET /health` сообщает готовность.

Точка входа `python -m services.harness.server`. [Адаптер](adapter.py) ·
[Остановка и восстановление](recovery.py) · [Dockerfile](../../docker/Dockerfile.services)

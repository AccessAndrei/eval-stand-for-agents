# harness

Python-адаптер Codex 0.159.3 запускает `app-server` на каждый turn и
возобновляет контекст по `thread_id` в `CODEX_HOME` сессии. Codex диспетчеризует
инструменты. Команды и файловые операции идут через `CONNECT` к Sandbox Manager,
который запускает `exec-server` в сандбоксе с рабочим каталогом `/work`.
[Агентный цикл](../../docs/harness.md) · [ADR харнесса](../../docs/adr/0001-codex-python.md) ·
[ADR транспорта](../../docs/adr/0003-stdio-transport.md)

Внутренний HTTP на 8083 с Bearer-токеном `HARNESS_TOKEN`. `POST /v1/runs`
запускает turn, `GET /v1/sessions/{session_id}/runs/{run_id}` отдаёт статус,
`POST /v1/sessions/{session_id}/runs/{run_id}/cancel` запрашивает отмену.
`DELETE /v1/sessions/{session_id}` удаляет временный контекст после остановки turn.
`GET /health` сообщает готовность и наличие свободного слота.

Точка входа `python -m services.harness.server`. [Адаптер](adapter.py) ·
[Остановка и восстановление](recovery.py) · [Dockerfile](../../docker/Dockerfile.services)

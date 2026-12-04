# gateway

Вход GUI, headless CLI и раннера БАФ. Gateway проверяет владельца сессии,
регистрирует SSH-экспорт, координирует монтирование и запуск turn, отдаёт
поток событий и сохраняет терминальный результат.
[ADR сессий](../../docs/adr/0006-mounted-client-runtime.md) · [ADR восстановления](../../docs/adr/0004-run-lifecycle.md)

Все маршруты требуют `Authorization: Bearer <CLIENT_TOKEN>`. При открытии
сессии и во всех запросах к ней клиент передаёт `X-Session-Proof`.

- `GET /health` сообщает готовность сервиса и наличие активных запусков
  через флаг `busy`.
- `POST /v1/sessions` открывает сессию, `GET /v1/sessions/{session_id}`
  возвращает её состояние.
- `POST /v1/sessions/{session_id}/tunnel` обменивается публичными ключами.
  `POST /v1/sessions/{session_id}/mount` ждёт SFTP-канала и запрашивает монтирование `/work`.
- `POST /v1/sessions/{session_id}/runs` принимает сообщение.
  `GET /v1/sessions/{session_id}/runs/{run_id}` возвращает состояние запуска.
- `GET /v1/sessions/{session_id}/runs/{run_id}/events?after=<seq>` отдаёт NDJSON
  после указанного номера.
- `POST /v1/sessions/{session_id}/runs/{run_id}/cancel` запрашивает отмену turn.
  `DELETE /v1/sessions/{session_id}` закрывает сессию.

Gateway сохраняет приватный JSONL сессии в `/state/.session-traces/<session_id>.jsonl`
на томе `gateway-state`. Записи содержат `trace_id`, этапы, исходы,
время и длительности, а для итогов запуска и учёта LLM - расход токенов.
Gateway исключает текст запросов, команды, вывод инструментов и секреты.

Точка входа `python -m services.gateway.server`. Compose публикует порт
`GATEWAY_PORT` на loopback хоста (по умолчанию `8080`).
[Сессии](sessions.py) · [Запуски](mounted_runs.py) · [Dockerfile](../../docker/Dockerfile.services)

# gateway

Gateway принимает подключения GUI, CLI и раннера БАФ. Он проверяет владельца
сессии, регистрирует SSH-экспорт, координирует монтирование и запуск turn,
передаёт события и сохраняет итог запуска.
[ADR сессий и восстановления](../../docs/adr/0006-mounted-client-runtime.md)

В Compose HTTP опубликован на loopback хоста через `GATEWAY_PORT` (по умолчанию
`8080`). Все маршруты требуют `Authorization: Bearer <CLIENT_TOKEN>`, сессионные
маршруты также требуют `X-Session-Proof`. В JSON-телах сессионных запросов
передаётся `"version": "v1"`. [Контракты](../../contracts/README.md)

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

[Исходники](server.py) · [Dockerfile](../../docker/Dockerfile.services)

# gateway

Вход GUI, headless CLI и раннера БАФ. Gateway проверяет владельца сессии,
регистрирует туннель, запускает turn, отдаёт поток событий и сохраняет
терминальный результат. [ADR сессий](../../docs/adr/0006-mounted-client-runtime.md)

Все маршруты требуют `Authorization: Bearer <CLIENT_TOKEN>`. Запросы сессии
также требуют `X-Session-Proof`, созданный клиентом при открытии.

| Маршрут | Назначение |
|---|---|
| `GET /health` | Готовность и наличие активных запусков |
| `POST /v1/sessions`, `GET /v1/sessions/{session_id}` | Открыть сессию, получить её состояние |
| `POST /v1/sessions/{session_id}/tunnel`, `POST /v1/sessions/{session_id}/mount` | Зарегистрировать SSH-ключи, смонтировать `/work` |
| `POST /v1/sessions/{session_id}/runs`, `GET /v1/sessions/{session_id}/runs/{run_id}` | Отправить сообщение, получить состояние запуска |
| `GET /v1/sessions/{session_id}/runs/{run_id}/events?after=<seq>` | Читать NDJSON с последнего полученного номера |
| `POST /v1/sessions/{session_id}/runs/{run_id}/cancel`, `DELETE /v1/sessions/{session_id}` | Отменить turn, закрыть сессию |

Точка входа `python -m services.gateway.server`. Compose публикует порт
`GATEWAY_PORT` на loopback хоста (по умолчанию `8080`).
[Сессии](sessions.py) · [Запуски](mounted_runs.py) · [Dockerfile](../../docker/Dockerfile.services)

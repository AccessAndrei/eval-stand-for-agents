# llm-proxy

Прокси передаёт поток Responses между Codex и провайдером и учитывает запросы
и токены по каждому запуску. Ключ провайдера передаётся прокси через окружение,
а Codex получает `inference_token` конкретного запуска.
[ADR провайдера](../../docs/adr/0005-api-provider.md)

Внутренний HTTP на `8000`. Для управляющих запросов нужен
`Authorization: Bearer <INTERNAL_TOKEN>`, для запросов к модели -
`Authorization: Bearer <inference_token>`.

- `GET /health` проверяет готовность процесса.
- `GET /v1/profiles/{profile}` проверяет профиль и возвращает его снимок.
- `POST /v1/runs/{proxy_ref}` открывает учёт для `session_id`, `run_id` и
  `provider_profile` и выдаёт `inference_token`.
- `GET /v1/runs/{proxy_ref}` возвращает статус, расход токенов и число запросов.
- `POST /v1/runs/{proxy_ref}/close` отменяет активный запрос к модели и закрывает учёт.
- `POST /v1/runs/{proxy_ref}/responses` выполняет потоковый запрос к модели.

Проверка live-профиля читает конфигурацию и проверяет наличие и формат ключа
локально. Несовместимый профиль даёт `422`, отсутствующий или синтаксически
некорректный ключ - `401 auth_error`. Если провайдер отвечает `401` или `403`,
прокси записывает `auth_error` в журнал запуска и возвращает Codex
`502 provider_error`. Прокси отправляет запросы без перенаправлений
и автоматических повторов.

Точка входа `python -m services.llm_proxy`.
[Исходники](../llm_proxy/app.py) · [Профили](../../config/profiles.json) · [Dockerfile](../../docker/Dockerfile.services)

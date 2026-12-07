# llm-proxy

Прокси передаёт поток Responses между харнесом и провайдером, учитывает запросы
и токены по каждому запуску. Профиль `api` читает API-ключ из окружения.
Профили `terra` и `luna` используют `OPENAI_API_KEY` для Responses API
на `https://api.openai.com/v1`, профиль `deepseek` использует
`OPENROUTER_API_KEY` для совместимого Responses API на
`https://openrouter.ai/api/v1`. Отдельный профиль `chatgpt_plan` читает
токен Sign in with ChatGPT из `SIWC_TOKEN_FILE`.
Харнес получает `inference_token` на один запуск.
[ADR провайдера](../../docs/adr/0005-api-provider.md) ·
[Профили](../../config/profiles.json)

Внутренний HTTP на `8000`. Для управляющих запросов нужен
`Authorization: Bearer <INTERNAL_TOKEN>`, для запросов к модели -
`Authorization: Bearer <inference_token>`.

- `GET /health` проверяет готовность процесса.
- `GET /v1/profiles/{profile}` проверяет профиль и возвращает его снимок.
- `POST /v1/runs/{proxy_ref}` открывает учёт для `session_id`, `run_id` и
  `provider_profile` и выдаёт `inference_token`.
- `GET /v1/runs/{proxy_ref}` возвращает статус, расход токенов и число запросов.
- `POST /v1/runs/{proxy_ref}/close` отменяет активный запрос к модели, закрывает учёт
  и передаёт Gateway метаданные первых 128 запросов для трейса сессии.
- `POST /v1/runs/{proxy_ref}/responses` выполняет потоковый запрос к модели.

[Исходники](app.py) · [Dockerfile](../../docker/Dockerfile.services)

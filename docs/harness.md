# Харнес

Сервис Harness использует открытый [Codex 0.159.3](https://github.com/openai/codex/tree/01fc69f4026735edfdf6789820549727a4867b11).

| Что | Где в коде | Как работает |
|---|---|---|
| Агентный цикл | [session/turn.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/session/turn.rs#L149-L166), [adapter.py](../services/harness/adapter.py). | Адаптер отправляет `turn/start` в отдельный `app-server`. Агентный цикл передаёт модели результаты инструментов. |
| Условие остановки цикла | [adapter.py](../services/harness/adapter.py). | Codex отдаёт `turn/completed`. Адаптер ограничивает время turn и для отмены вызывает `turn/interrupt`. |
| Диспетчеризация тулов | [tools/router.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/tools/router.rs#L228-L359), [settings.py](../services/harness/settings.py), [политика MCP](../config/codex-requirements.toml). | Codex маршрутизирует команды и файловые операции в удалённую среду `sandbox`. |
| Сборка контекста | [session/turn.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/session/turn.rs#L479-L510), [client.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/client.rs#L941-L959). | Codex собирает запрос из истории, инструкций и инструментов. `thread/start` и `thread/resume` используют `CODEX_HOME` сессии в tmpfs. |
| Обработка ошибок тулов | [tools/parallel.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/tools/parallel.rs#L69-L114), [контракты](../contracts/README.md). | Результат с ошибкой инструмента поступает в агентный цикл. Потеря связи с исполнителем завершает turn как `transport_error`. |
| Адаптер к протоколу сандбокса | [relay.py](../services/harness/relay.py), [Sandbox Manager](../services/sandbox_manager/manager.py). | Stdio relay передаёт поток exec-server через CONNECT. |
| Конфигурация пары «харнес + LLM» | [docker-compose.yml](../docker-compose.yml), [profiles.json](../config/profiles.json). | `HARNESS_URL` в Gateway задаёт адрес совместимого сервиса харнеса. Профиль сессии задаёт модель и провайдера. Codex обращается к Responses API прокси с токеном запуска. |

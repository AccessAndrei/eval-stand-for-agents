# Харнес

Харнес - Codex 0.159.3, commit `01fc69f4026735edfdf6789820549727a4867b11`. Python-адаптер управляет штатным `app-server`. [Исходный код Codex](https://github.com/openai/codex/tree/01fc69f4026735edfdf6789820549727a4867b11)

| Что | Где в коде | Как работает |
|---|---|---|
| Агентный цикл | [upstream session/turn.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/session/turn.rs) | Штатное чередование Responses и инструментов до завершения или прерывания turn |
| Условие остановки цикла | [adapter.py](../services/harness/adapter.py), [recovery.py](../services/harness/recovery.py) | Цикл завершается после ответа модели, отмены, таймаута или ошибки среды. При исчерпании бюджета прокси отклоняет следующий запрос к модели. |
| Диспетчеризация тулов | [upstream tools/router.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/tools/router.rs) | Выбор штатного обработчика инструмента |
| Сборка контекста | [upstream client_common.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/client_common.rs), [client.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/client.rs) | Форматирование истории, инструкций и инструментов для Responses |
| Обработка ошибок тулов | [upstream tools/router.rs](https://github.com/openai/codex/blob/01fc69f4026735edfdf6789820549727a4867b11/codex-rs/core/src/tools/router.rs), [adapter.py](../services/harness/adapter.py) | Результат команды с ошибкой доступен модели в текущем turn. Обрыв канала исполнителя завершает попытку без повтора команды. |
| Адаптер к протоколу сандбокса | [relay.py](../services/harness/relay.py), [tunnel.py](../services/sandbox_manager/tunnel.py) | Relay передаёт JSON-RPC между stdio Codex и CONNECT к Sandbox Manager. Менеджер открывает stdio `exec-server` внутри сандбокса с рабочим каталогом `/work`. |
| Конфигурация пары «харнес + LLM» | [profiles.json](../config/profiles.json), [settings.py](../services/harness/settings.py) | Профиль выбирает модель и провайдера. Codex обращается к LLM-прокси с токеном текущего запуска. API-ключ провайдера хранится у прокси. |

Python-адаптер запускает новый `app-server` на каждое сообщение и передаёт
`thread/start` или `thread/resume` через stdio. Контекст хранится во временном
`CODEX_HOME` сессии. `include_local=false` и `cwd=/work` направляют инструменты
в единственную удалённую среду. Отмена завершает запуск и требует подтверждения
остановки писателей перед следующим сообщением. [Устройство сессии](adr/0006-mounted-client-runtime.md)

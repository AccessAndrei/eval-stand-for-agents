# eval-stand-for-agents: среда исполнения агента

## Что это

Стенд сравнивает пары «харнес + LLM» на задачах базисных агентских функций
(БАФ). Codex работает в изолированных Docker-сандбоксах, а VolumeDriver v2
монтирует папку клиента в `/work` через SSHFS.

## Архитектура

![Архитектура](docs/images/mounted_runtime_architecture.svg)

[Харнес](docs/harness.md) · [Контракты](contracts/README.md) ·
[Архитектурные решения](docs/adr/README.md)

## Запуск сервера

Нужны Docker Engine на Linux или Linux-ВМ Docker Desktop с Compose, Buildx,
cgroup v2 и `/dev/fuse`. В `.env` задайте каждому `*_TOKEN` отдельную
случайную строку от 24 символов. Для профиля `api` заполните `MODEL_ID`,
`MODEL_API_KEY` и `MODEL_ENDPOINT`.

```bash
cp .env.example .env
docker compose up --build
docker compose down -v
```

## Клиент

Установите зависимости, задайте `CLIENT_TOKEN` сервера и запустите клиент
с выбранной локальной папкой.

```bash
uv sync --locked --python 3.13 --no-dev --group gui
.venv/bin/python -m client.gui --directory /path/to/folder --profile api
```

Откройте `http://127.0.0.1:8765`, выберите режим и подключитесь.
Для удалённого сервера укажите `--gateway`.
[Клиент и headless CLI](client/README.md)

## Тесты

Перед офлайн-тестами выполните `uv sync --locked --python 3.13` и
`make test-images`.

| Команда | Что запускает |
|---|---|
| `make test-ci` | Компонентные, UI и инфраструктурные тесты, smoke-БАФ без внешней сети |
| `make test-ui` | UI-микросценарии клиента с mock Gateway |
| `make test-infra` | Инфраструктурные тесты с SSHFS и mock LLM |
| `make baf PAIR=codex-terra PLAN=baf/PLAN.json OUTPUT=results/baf/run` | Полный БАФ для одной пары |
| `make bench-fs` | Замеры файловой системы через SSHFS |
| `make bench-sandbox` | Замеры запуска сандбокса, `exec` и памяти |

Полную кампанию трёх пар и пересчёт результатов выполняют командами из
[режимов прогона БАФ](baf/README.md#режимы-прогона). Замеры среды требуют
работающий mock-стек на хосте Docker.

## Структура

```text
services/                      Gateway, харнес, Sandbox Manager, LLM Proxy и сервисы монтирования
client/                        локальный Web UI и headless CLI
contracts/                     схемы протоколов
baf/                           задачи БАФ и раннер
tests/ui/                      UI-микросценарии клиента
tests/infra/                   инфраструктурные тесты
docs/adr/                      архитектурные решения
docs/harness.md                устройство харнеса
docs/baf.md                    задачи БАФ и правила оценки
docs/report.md                 замеры, матрица БАФ × пара, выводы
results/                       исходные результаты прогонов
```

## Модели

Codex использует GPT-6.1 Terra Max (`gpt-6.1-terra`, индекс 51),
GPT-6 Luna Max (`gpt-6-luna`, 28) и DeepSeek V4.1 Flash
1017 Max (`deepseek/deepseek-v4.1-flash-1017`, 32). Индексы проверены
6 декабря 2026 года. [Результаты](docs/report.md)

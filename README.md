# eval-stand-for-agents: среда исполнения агента

## Что это

Стенд сравнивает пары «харнес + LLM» по базисным агентским функциям (БАФ).
Codex выполняет инструменты в изолированном Docker-сандбоксе. Docker
подключает выбранную папку клиента в `/work` через VolumeDriver v2, SSHFS
и обратное SSH-соединение.

## Архитектура

![Архитектура](docs/images/mounted_runtime_architecture.svg)

[Агентный цикл](docs/harness.md) · [Контракты v1](contracts/README.md) ·
[Архитектурные решения](docs/adr/README.md)

## Запуск сервера

Нужны локальный Docker Engine на Linux или в Linux-ВМ, включая Docker
Desktop на macOS, а также Compose, Buildx и `uv`. Настройте одну vCPU,
cgroup v2 и `/dev/fuse`. Выделите под Docker от 32 ГиБ диска с учётом
занятого места и остановите стек перед сборкой. Sandbox Manager
регистрирует собранный из исходников VolumeDriver v2 при запуске.

```bash
uv sync --frozen
cp .env.example .env  # при первой настройке
```

В `.env` задайте отдельный случайный токен длиной от 24 символов для
каждой переменной `*_TOKEN`. Задайте `DOCKER_PLATFORM=linux/arm64` или
`DOCKER_PLATFORM=linux/amd64` по архитектуре Docker Engine.

- **Live.** Оставьте `COMPOSE_FILE=docker-compose.yml:docker/compose.live.yml`.
  Для профиля `api` задайте `MODEL_ID`, `MODEL_API_KEY` и `MODEL_ENDPOINT`
  (базовый HTTPS URL Responses-совместимого API без `/responses`).
- **Mock.** Укажите `COMPOSE_FILE=docker-compose.yml:docker/compose.mock.yml`.
  Для демо и контрольного прогона добавьте
  `MOCK_SCRIPT_PATH=/mock-scripts/baf-smoke/control-playlist.json`.

Один раз создайте BuildKit с лимитами 1 vCPU, 7 ГБ RAM и одним одновременно
исполняемым шагом.

```bash
docker buildx create --name eval-stand-compose --driver docker-container \
  --driver-opt 'image=moby/buildkit:v0.34.2@sha256:c5f8862f52499773af85bc07695b2379ef08e8002352b0df2c4864c91d78dabe' \
  --driver-opt memory=7000000000 --driver-opt memory-swap=7000000000 \
  --driver-opt cpu-quota=100000 --driver-opt cpu-period=100000 \
  --driver-opt restart-policy=no --buildkitd-config docker/buildkit.toml
export BUILDX_BUILDER=eval-stand-compose
export COMPOSE_PARALLEL_LIMIT=1
docker compose up --build
```

`make up` выполняет preflight, собирает образы, останавливает сборщик и
запускает стек в фоне. `docker compose down` сохраняет тома с историей,
`docker compose down -v` удаляет их. `make down` проверяет освобождение
сандбоксов, рабочих томов и плагина перед удалением томов Compose.

Перед обновлением остановите прежний стек командой `docker compose down`
из старой рабочей копии с её настройками Compose, чтобы Sandbox Manager
удалил свой VolumeDriver. В v1 изменились форматы запроса и ответа `/tunnel`,
поэтому обновляйте клиент и сервер вместе. При переходе с v0 задайте новые
`COMPOSE_PROJECT_NAME` и `PROJECT_ID`. Харнесу нужен чистый том состояния,
поскольку формат квитанций изменился.

## Клиент

На macOS запустите `.venv/bin/python -m client.gui`. Введите адрес Gateway,
`CLIENT_TOKEN` и профиль. Выберите папку и режим `ro` или `rw`.
[Установка, подключение к удалённому серверу и headless CLI](client/README.md)

## Тесты

| Команда | Что запускает |
|---|---|
| `make test-ci` | Unit/UI, инфраструктурные тесты и smoke-БАФ на подготовленных образах без внешней сети |
| `make test-ui` | [UI-микросценарии клиента](tests/ui/README.md) с mock Gateway |
| `make test-infra` | Инфраструктурные тесты с SSHFS и mock LLM |
| `.venv/bin/python -m baf.runner.campaign run PLAN.json OUTPUT_DIR` | Кампания сравнения пар на курсовых и собственных задачах, включая составные, по три повтора |
| `make bench-fs` | Замеры `stat`, обхода дерева, чтения и записи через SSHFS |
| `make bench-sandbox` | Замеры запуска сандбокса, `exec` и памяти |

Контрольный прогон запускается на mock-стеке с `control-playlist.json`
командой `make baf DATASET=baf/control.yaml PROFILE=mock`.
Замеры запускаются по очереди на хосте Docker с работающим mock-стеком
и закрытыми клиентскими сессиями. По умолчанию сохраняются 10 повторов,
медиана и p95 в `results/bench-*/report.json`.

[План кампании и офлайн-агрегация](baf/README.md#режимы-прогона) ·
[Подготовка образов для CI](tests/infra/README.md) ·
[Отчёт и измерения](docs/report.md) · [Результаты и CI](results/README.md) ·
Трейсы ЧП2 [успешной сессии](results/checkpoint-2/success.jsonl) и [отмены](results/checkpoint-2/cancel.jsonl).

## Структура

```text
services/                      gateway, harness, sandbox_manager, workspace_broker, workspace_driver, llm_proxy
client/                        десктоп-клиент и headless CLI
contracts/                     схемы протоколов
baf/                           задачи БАФ и раннер
tests/ui/                      UI-микросценарии клиента
tests/infra/                   инфраструктурные тесты
docs/adr/                      архитектурные решения
docs/harness.md                устройство харнесса
docs/baf.md                    свои БАФ и правила оценки
docs/report.md                 замеры, матрица БАФ × пара, выводы
results/                       результаты прогонов
```

## Модели

Для зачётного сравнения нужна точная версия модели с Intelligence Index
не ниже порога DeepSeek Flash на дату выбора. В историческом прогоне
Codex 0.159.3 + `gpt-6-luna` индекс модели был не выше 28, порог DeepSeek
V4.1 Flash 1017 составлял 33 на 21 ноября 2026 года. Этот прогон вне зачёта.
[Требования курса](https://github.com/deeppavlov/agentic-course-itmo/blob/main/projects/README.md#0-1-модели) ·
[Модели и результаты](docs/report.md)

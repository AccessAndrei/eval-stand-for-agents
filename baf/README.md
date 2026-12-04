# БАФ — базисные агентские функции

БАФ проверяют чтение, поиск, создание и редактирование файлов, использование
инструментов, генерацию кода, рассуждение, синтез и следование заданному стилю.
[Инфраструктурные тесты](../tests/infra/README.md)

Курсовой набор содержит 24 атомарные и три составные задачи, собственный - 12.
[Курсовой каталог](catalog.yaml) · [Собственный набор](own.yaml) ·
[Обоснование собственных задач](../docs/baf.md) · [Пример B1.1](B1-read/B1.1-service-port)

## Формат задачи

```
baf/<БАФ>/<задача>/
├── task.yaml    # id, baf, level, messages, timeout_s, answer_file, fixture_files
├── fixture/     # исходное содержимое workdir, копируется в чистую папку перед запуском
└── check.py     # программный чекер: получает путь к итоговой папке, печатает JSON {"pass": bool, "reason": str}
```

Правила

- Чекер оценивает итоговые файлы. Задачи Б6 проверяются скрытыми тестами.
- Атомарная задача проверяет одну функцию и укладывается в минуты.
- Каждая попытка получает побайтовую копию фикстуры в чистой локальной папке.
  Лимит фикстуры - 256 файлов и 1 000 000 байт.
- Эталоны и скрытые тесты хранятся вне `fixture/`. Доверенные чекеры
  запускаются на стороне клиента, код агента - в одноразовом
  изолированном Docker-контейнере.

Для B5.1 проверяются числовой ответ, неизменность входных файлов и
доказательство точного вызова исходного скрипта. Доказательство связывает
`run_id`, `thread_id`, `turn_id` и `item_id` с началом и завершением
`commandExecution`, вызовом Python с `-I -S` из `/work`, кодом возврата 0
и манифестом защищённых входов. [Чекер B5.1](B5-tool/B5.1-median/check.py)

## Режимы прогона

| Режим | Состав | Повторы | Где |
|---|---|---|---|
| smoke-БАФ | `level: simple`, по одной на Б1-Б9 | 1 | CI проверяет завершение, файл результата и очистку |
| полный | 27 курсовых и 12 собственных задач, включая составные | 3 на пару | Сравнение качества пар по вердиктам чекеров |

Smoke запускает и останавливает mock-стек на готовых образах. Раннер берёт
задачи из `smoke.yaml`, а mock-провайдер воспроизводит сценарии из плейлиста.
[Набор smoke](smoke.yaml) · [Подготовка образов](../tests/infra/README.md)

```bash
make baf-smoke
```

Контрольный прогон выполняет по одной попытке для B1.1-Б5.1. Для `mock`
запустите стек с записью `control-playlist.json`, для `api` - с реальной моделью.
Раннер читает `CLIENT_TOKEN` и `GATEWAY_URL` или `GATEWAY_PORT` из окружения и
`.env`. [Запуск сервера](../README.md#запуск-сервера)

```bash
make baf DATASET=baf/control.yaml PROFILE=mock
```

Для полной кампании подготовьте по live-стеку на модель в общей среде с
фиксированными лимитами. На одном Docker Engine задайте разные
`COMPOSE_PROJECT_NAME`, `PROJECT_ID`, `GATEWAY_PORT` и `WORKSPACE_SSH_PORT`.
Соберите образы всех проектов при остановленных стеках, по очереди используя
env-файл каждого проекта. [Настройка live-стека](../README.md#запуск-сервера)

```bash
COMPOSE_PARALLEL_LIMIT=1 docker compose --env-file .env.pair build --builder eval-stand-compose
```

После сборки всех образов остановите сборщик командой
`docker buildx stop eval-stand-compose`. Затем запустите каждый стек со своим env-файлом.

```bash
docker compose --env-file .env.pair up --no-build --pull never -d --wait --wait-timeout 360
```

Грейдер требует локальный Unix-сокет Docker с поддержкой лимитов CPU,
памяти, swap и PID, а также образ `eval-stand-sandbox:0.159.3`. Если образ
собран только на сервере Gateway, соберите `codex-source` и `sandbox-image`
на Docker Engine раннера под его архитектуру.

Файл `PLAN.json` содержит массив `pairs`. Раннер live-кампании принимает
две или три различные пары. Для зачётного сравнения нужны три пары.

- `id` - уникальный идентификатор по шаблону `[a-z0-9][a-z0-9_-]{0,62}`.
- `gateway` - URL Gateway без пути и секретов, `profile` - имя профиля (для live-стека из README это `api`).
- `harness_commit` - 40 шестнадцатеричных символов в нижнем регистре, commit харнеса.
- `model_evidence` - точная версия модели из `MODEL_ID` (`model_version`),
  индекс (`intelligence_index`), время проверки (`checked_at`, ISO 8601),
  источник рейтинга (`source`) и `comparison: "exact"`. Для пороговой версии
  DeepSeek Flash укажите `baseline_model_version`, `baseline_intelligence_index`
  и `baseline_source`. Индекс выбранной модели должен достичь этого порога.
- `token_env` - имя переменной окружения с токеном клиента. По умолчанию
  `CLIENT_TOKEN`. Для стеков с разными токенами экспортируйте их в разные переменные.
- `environment` - данные оператора о фактической среде, нужны для зачёта.
  Укажите `server_commit` (тот же commit, что у клиента), `sandbox_image_id`
  и `harness_image_id` (поле `.Image` запущенных контейнеров из
  `docker inspect`), `mount_type: "fuse.sshfs"` для `/work` и `mount_version`
  из пакета SSHFS, указанного в сборке `workspace-driver`. В `limits`
  передайте положительные целые `nano_cpus`, `memory_bytes`, `pids`,
  `tmpfs_bytes` сандбокса и `workspace_write_bytes` (лимит дерева раннера
  до вычета байтов фикстуры). Для замера сандбокса достаточно открыть сессию.
  Параметры должны совпадать у всех пар. При разных `harness_commit` может
  отличаться `harness_image_id`. [Версия SSHFS в Dockerfile](../docker/Dockerfile.services)

Для промежуточного запуска доступны `--scope course|own` и `--repeats N`.
При техническом пропуске раннер сохраняет отчёт и останавливается. Для
продолжения повторите команду с теми же исходниками, планом и параметрами.
Раннер запускает только новые пачки. Пропуски остаются в сводке и исключают
пару из зачёта. Если начатая пачка осталась без отчёта, раннер выдаёт ошибку.

```bash
.venv/bin/python -m baf.runner.campaign run PLAN.json OUTPUT_DIR
.venv/bin/python -m baf.runner.campaign aggregate OUTPUT_DIR
```

Сводка `OUTPUT_DIR/summary.json` содержит доли успеха среди проверенных
и запланированных попыток, разброс времени и токенов, технические исходы
и результаты проверки свойства базиса. `complete_model_qualified_pairs`
считает полные пары с подтверждённым допуском модели. Для `countable_pairs`
также нужны сведения оператора обо всех парах. В этом случае
`environment.verification` получает значение `operator_attested`. По отчётам
v1 раннер сверяет сборку Codex и параметры модели.

Кампания пишет отчёты в `OUTPUT_DIR/raw/PAIR/REPEAT/{course,own}/<batch-id>/report.json`.
Отчёт хранит исходы исполнения, сбора, проверки и очистки, время и токены.
Рабочие файлы и трейсы сохраняются локально рядом с отчётом.
[Схема отчёта v1](../contracts/mounted_report.schema.json)

Пример офлайн-импорта собирает один исторический повтор Luna из трёх
сохранённых отчётов v1.

```bash
archive_dir=$(mktemp -d)
.venv/bin/python - "$archive_dir/plan.json" <<'PY'
import json
import sys
from pathlib import Path

archive = Path("results/checkpoint-2")
report = json.loads((archive / "course/report.json").read_text())
pair = {
    "id": "luna",
    "profile": report["provider_profile"],
    "harness_commit": report["tasks"][0]["result"]["provenance"]["commit"],
    "model_evidence": json.loads((archive / "luna-aa.json").read_text()),
}
Path(sys.argv[1]).write_text(json.dumps({"pairs": [pair]}))
PY
.venv/bin/python -m baf.runner.campaign aggregate "$archive_dir/campaign" \
  --plan "$archive_dir/plan.json" --repeats 1 \
  --report luna/1/course=results/checkpoint-2/course/report.json \
  --report luna/1/own=results/checkpoint-2/own/report.json \
  --report luna/1/own=results/checkpoint-2/own-remaining/report.json
```

Дополнительная пачка может заполнить ранее незапущенные задачи того же
повтора. Повторный импорт начатой попытки считается ошибкой. Офлайн-сводка
Luna сохраняет результат с отметкой о неподтверждённом допуске к зачёту.
[Исходные отчёты](../results/README.md)

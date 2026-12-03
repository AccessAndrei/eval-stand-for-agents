# Результаты прогонов

Раннер сохраняет `report.json`, события и собранные файлы каждой попытки в каталоге результатов. Сводные метрики приведены в [отчёте проекта](../docs/report.md).

## Live на OpenAI Responses API

21 ноября 2026 года выполнен промежуточный прогон через mounted v1. В отчётах сохранены ссылки на трейсы каждой начатой попытки. Рабочие папки доступны локально.

| Набор | Результат | Отчёт |
|---|---|---|
| Короткий B1.1 | 1/1, отдельно от кампании | [B1.1](checkpoint-2/short/report.json) |
| Курсовой | 25 прошли, 2 неверных ответа | [27 задач](checkpoint-2/course/report.json) |
| Собственный | 10 прошли, 1 неверный ответ, 1 технический пропуск | [Первая пачка до сбоя провайдера](checkpoint-2/own/report.json), [восемь ранее незапущенных задач](checkpoint-2/own-remaining/report.json) |

Локальные отчёты v0 от 20 ноября находятся в `results/api-live-20261120t101938z/`.

- `7a8aeceacc934547957d7494993a2c5e/report.json` - короткий прогон B1.1.
- `c6258047cee54bb0a7cf1d8ecba55200/report.json` - контрольный прогон B1.1–B5.1.

## Опубликованные сводки

| Результат | Данные |
|---|---|
| `make test-ci` на Linux-ВМ Docker Desktop | [Три группы тестов, исходы сбоев и очистка](checkpoint-2/ci-summary.json), [успешный трейс](checkpoint-2/success.jsonl), [трейс отмены](checkpoint-2/cancel.jsonl) |
| Чистая сборка Codex и серверных образов в Linux-ВМ на 32 ГиБ | [Версии, команда и замеры свободного места](checkpoint-2/clean-build.json) |
| Производительность SSHFS и сандбокса, по 10 повторов | [Файловые операции](checkpoint-2/bench-fs.json), [cold start, exec и память](checkpoint-2/bench-sandbox.json) |
| Контрольный прогон Luna от 2026-11-06 | [Отчёт](d72a5329d7aa4117bb41aa7995be74c9/report.json) |
| Инфраструктурные проверки от 2026-11-06 | [Сводка](offline-suite-20261106T212147Z-ec76a0/summary.json) |
| Python-тесты от 2026-11-07 | [JUnit](validation-2026-11-07/python-tests.xml) |
| Сборка Codex | [Проверка бинарника](source-build-20261106T163231Z/verification.json), [происхождение](source-build-20261106T163231Z/provenance.runtime.json) |

Подробные журналы и копии файлов хранятся локально. [Команды воспроизведения](../README.md#тесты)

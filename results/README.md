# Результаты прогонов

[Матрица БАФ](../docs/report.md#матрица-баф--пара) ·
[Замеры среды](runtime/benchmarks-20261205.json) ·
[Реестр отчётов БАФ](baf/campaign-20261207-all-max-100k-2jobs/reports.json) ·
[Манифест кампании](baf/campaign-20261207-all-max-100k-2jobs/manifest.json)

Сводка полной кампании пересчитывается из сырых отчётов из корня репозитория.

```bash
.venv/bin/python -m baf.runner.campaign aggregate results/baf/campaign-20261207-all-max-100k-2jobs
```

[Сводка](baf/campaign-20261207-all-max-100k-2jobs/summary.json) содержит
`pairs[].by_baf`, `pairs[].attempts` и `pairs[].basis`. В матрице указаны
сквозные успехи, медиана и стандартное отклонение времени turn и суммарный
расход токенов. Для составных задач показатели вычисляются по `task_id`.

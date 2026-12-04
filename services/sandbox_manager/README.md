# sandbox-manager

Sandbox Manager через Docker socket создаёт контейнер сандбокса и именованный
том на сессию. Docker передаёт `workspace_ref` и `mode` управляемому VolumeDriver.
Плагин монтирует папку через SSHFS в режиме `passive` по Unix-сокету Workspace
Broker. Docker подключает том в `/work` с `volume-nocopy`. Менеджер подтверждает
готовность по статусу тома и монтированию в контейнере.
[ADR монтирования и изоляции](../../docs/adr/0006-mounted-client-runtime.md)

На внутреннем HTTP-порту `8081` Gateway предъявляет Bearer-токен
`MANAGER_TOKEN`. `GET /health` проверяет готовность Docker, образа и плагина.
`POST /v1/environments/admit` занимает один из двух слотов до открытия SSH,
`POST /v1/environments` создаёт среду. `GET /v1/environments/by-session/{session_id}`
возвращает состояние, `DELETE` на том же пути освобождает среду и блокирует
запоздавшее создание. Три операции используют `POST` под `/v1/environments/{handle}`.

- `/runs` резервирует turn.
- `/collect` останавливает писателей и собирает метаданные.
- `/release` удаляет контейнер и том.

`DELETE /v1/environments/admit` возвращает слот после закрытия SSH-экспорта.
На `8082` запрос `CONNECT /v1/environments/{handle}` проверяет Bearer-токен,
проект, сессию, handle и активный `run_id` перед запуском
`codex exec-server --listen stdio`.
[Контракты](../../contracts/README.md) · [ADR транспорта](../../docs/adr/0003-stdio-transport.md)

`POST /v1/shutdown` закрывает приём сессий и очищает среды менеджера.
Менеджер регистрирует плагин при запуске и удаляет его после освобождения
томов при остановке. `make down` останавливает Compose-проект, проверяет
очистку и при успехе удаляет контейнеры и тома Compose.
[Реализация остановки](../../scripts/shutdown.py)

Точка входа `python -m services.sandbox_manager.server`.
[Исходники](../sandbox_manager/manager.py) · [Dockerfile](../../docker/Dockerfile.services)

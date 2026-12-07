# sandbox-manager

Sandbox Manager через Docker socket создаёт контейнер и том на сессию,
управляет их жизненным циклом. VolumeDriver монтирует папку клиента через
SSHFS `passive` по каналу Workspace Broker. Docker подключает том в `/work`
с `volume-nocopy`.
[ADR монтирования и изоляции](../../docs/adr/0006-mounted-client-runtime.md) ·
[ADR транспорта](../../docs/adr/0003-stdio-transport.md)

Внутренний HTTP на `8081` с Bearer-токеном `MANAGER_TOKEN`.

- `GET /health` проверяет доступность Docker, образа сандбокса и VolumeDriver.
- `POST` и `DELETE /v1/environments/admit` резервируют и освобождают слот SSH-экспорта.
- `POST /v1/environments` создаёт среду.
- `GET` и `DELETE /v1/environments/by-session/{session_id}` возвращают состояние и
  освобождают среду с блокировкой запоздавшего создания.
- `POST /v1/environments/{handle}/runs` резервирует turn,
  `/collect` останавливает процессы записи и собирает метаданные,
  `/release` удаляет контейнер и том.

На `8082` запрос `CONNECT /v1/environments/{handle}` проверяет Bearer-токен,
проект, сессию, handle и активный `run_id`. После проверки менеджер открывает
канал к `codex exec-server --listen stdio` в сандбоксе.
[Контракты](../../contracts/README.md)

[Исходники](manager.py) · [Dockerfile](../../docker/Dockerfile.services)

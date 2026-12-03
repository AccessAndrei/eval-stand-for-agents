# ADR-0006: Смонтированные сессии, транспорт и сеть

- Статус: accepted
- Дата: 2026-11-20

## Контекст

Клиент macOS подключает локальную папку в Linux-ВМ Docker Desktop.
Сессия связывает владельца, папку, сандбокс и thread Codex. Отмена одного
сообщения должна позволять продолжить разговор в том же `/work`.

## Решение

- **Транспорт клиента.** HTTP v1 для управления и NDJSON с `seq` для событий.
  Gateway сохраняет хеш подтверждения владельца и fingerprint запроса до
  выделения ресурсов. При потере ответа идентичный запрос возвращает прежнее
  состояние. При обрыве HTTP клиент продолжает чтение с `after=<seq>`.
  Устойчивый журнал хранит идентификаторы, исходы и метрики. Текст сообщений
  остаётся в ограниченном буфере событий и временном контексте Codex.
- **Монтирование.** Клиент экспортирует папку по SFTP и сам открывает обратный
  SSH-туннель к Workspace Broker. Брокер связывает публичный ключ клиента с
  сокетом сессии. Sandbox Manager регистрирует собственный Docker VolumeDriver.
  Драйвер запускает SSHFS с доступом к `/dev/fuse` и `CAP_SYS_ADMIN`, через
  Unix-сокет достигает экспорта и возвращает Docker путь монтирования.
  Engine передаёт готовый том в контейнер как `/work`.
- **Права на файлы.** `ro` подходит для анализа, `rw` разрешает правки и действует
  в пределах квот. SFTP ограничен выбранным деревом, исключает `.git`, симлинки
  и внешние ссылки. Защищённые входы B5.1 читаются в `rw`, запись в них запрещена.
  Хранилище контекста харнесса находится в отдельном tmpfs. SSHFS использует
  синхронную запись и отключённые кэши дерева и атрибутов. При замене файла
  на клиенте запись через устаревший открытый дескриптор отклоняется.
- **Сессии.** Один сандбокс на сессию и один активный turn в ней. Независимые
  сессии получают отдельные тома, контексты и полномочия в пределах лимита
  допуска. У каждого turn свой `run_id`, токен inference и бюджет. Новый
  `app-server` вызывается с `thread/start` или `thread/resume`.
- **Завершение.** При отмене менеджер закрывает exec-server/relay, ставит
  сандбокс на паузу и через доверенный служебный контейнер останавливает
  процессы UID агента. После снятия паузы проверяет их отсутствие.
  Прокси отзывает токен и закрывает запрос к модели.
  Следующий turn разрешён после подтверждения остановки, сбора метаданных
  и безопасного продолжения контекста. При незавершённой очистке сессия
  блокируется до сверки ресурсов.
- **Сеть и полномочия.** Gateway и SSH Broker слушают loopback хоста. Служебное
  HTTP работает во внутренней сети `control`, файловый канал проходит через
  SSH и Unix-сокет. Сандбокс и драйвер используют `network none`. Команды
  выполняются с непривилегированным UID, `cap-drop ALL`, `no-new-privileges` и
  read-only root. Docker socket есть у Sandbox Manager, ключ модели хранится
  у LLM-прокси. В live-стеке прокси отправляет inference на настроенный endpoint
  по HTTPS. В mock-стеке маршрут прокси наружу отключён.

[Compose](../../docker-compose.yml) · [Драйвер](../../services/workspace_driver/config.json) ·
[Экспорт клиента](../../client/export.py) · [Транспорт инструментов](0003-stdio-transport.md)

## Альтернативы

| Вариант | Плюсы | Минусы | Почему не выбран |
|---|---|---|---|
| Один app-server на сессию | Один процесс держит контекст чата | `turn/interrupt` оставлял exec-server и писателей активными | Новый процесс на turn даёт проверяемую границу остановки |
| WebSocket клиент ↔ сервер | Один двусторонний канал | После обрыва нужен отдельный протокол дочитывания | HTTP позволяет запрашивать состояние и NDJSON независимо |
| WebDAV + rclone | Файловый доступ по HTTP | При VFS-кэше запись может дойти до клиента после закрытия файла с задержкой | Нужна проверяемая граница записи перед локальным чекером. [rclone mount](https://rclone.org/commands/rclone_mount/) |
| NFS + WireGuard | Нативный каталог Linux | Нужны VPN, NFS-экспорт и отдельное управление правами | SSHFS использует один файловый канал, привязанный к сессии. [WireGuard](https://www.wireguard.com/) |
| Docker socket в харнессе | Меньше посредников | Харнес получает полномочия Docker-хоста | Доступ к Docker сосредоточен в менеджере |
| Сетевой доступ из сандбокса по allowlist | Инструменты могут обращаться к заданным хостам | Требуется отдельная проверка адресов, DNS и маршрутов | Текущим задачам достаточно файлов и модели через отдельные каналы |

## Последствия

При потере SSHFS файловый доступ прерывается. Gateway завершает активный
turn с `transport_error` и `workspace_mount_lost`, отмечает сбор неполным и
закрывает сессию. Клиент получает ошибку в потоке или при запросе статуса.
Пользовательские файлы остаются на клиенте, сервер хранит метаданные.
Для оценки БАФ раннер ждёт остановки писателей и завершения операций
экспорта. Неподтверждённое состояние даёт технический пропуск.

При потере HTTP turn продолжает работу, пока доступен файловый канал.
Клиент дочитывает события по курсору. Если буфер уже вытеснил часть
событий, интерфейс показывает доступный остаток и сохранённый итог.
При перезапуске команды не переисполняются. Менеджер сверяет ресурсы и
освобождает те, для которых продолжение сессии подтвердить не удаётся.
[Инфраструктурные сценарии](../../tests/infra/README.md) · [Сводки и трейсы](../../results/README.md)

### Воспроизведение

Сценарий запускает команду записи и удерживает mock-запрос. Затем отменяет
turn, проверяет остановку, возобновляет чат в том же `/work` и сверяет
раздельный расход токенов. Для демо на ARM64 используйте одноядерный
Docker Engine с FUSE и BuildKit. На x86_64 замените `linux/arm64` на `linux/amd64`.
[Подготовка сервера](../../README.md#запуск-сервера)

```bash
uv sync --frozen
export DOCKER_DEFAULT_PLATFORM=linux/arm64
export COMPOSE_PARALLEL_LIMIT=1
umask 077
probe_dir=$(mktemp -d)
probe_project="eval-resume-probe-$(openssl rand -hex 4)"
probe_env="$probe_dir/compose.env"

.venv/bin/python - "$probe_env" "$probe_project" <<'PY'
import secrets
import socket
import sys
from pathlib import Path

env_path, project = sys.argv[1:]
with socket.socket() as listener:
    listener.bind(("127.0.0.1", 0))
    ssh_port = listener.getsockname()[1]
settings = {
    "COMPOSE_PROJECT_NAME": project,
    "PROJECT_ID": project,
    "DOCKER_PLATFORM": "linux/arm64",
    "GATEWAY_PORT": "0",
    "WORKSPACE_SSH_PORT": str(ssh_port),
    "PROBE_CONTEXT": "context-" + secrets.token_hex(20),
}
for service in ("CLIENT", "MANAGER", "HARNESS", "PROXY", "BROKER"):
    settings[service + "_TOKEN"] = secrets.token_urlsafe(32)
Path(env_path).write_text("".join(f"{key}={value}\n" for key, value in settings.items()))
PY

resume=(docker compose --env-file "$probe_env" -p "$probe_project"
  -f docker-compose.yml -f docker/compose.mock.yml -f docker/compose.single-cpu.yml
  -f docker/compose.resume-probe.yml)

"${resume[@]}" up --build --wait --wait-timeout 360
probe_gateway="http://$("${resume[@]}" port gateway 8080)"
.venv/bin/python -m tests.infra.mounted_resume_probe \
  --project "$probe_project" --gateway "$probe_gateway" --env-file "$probe_env"
"${resume[@]}" down -v
```

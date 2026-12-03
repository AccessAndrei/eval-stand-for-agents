# Десктоп-клиент

Клиент macOS использует Tkinter, общий асинхронный HTTP-клиент и AsyncSSH.
Установите зависимости из `uv.lock` в окружение Python с Tk. Команда
`python -m tkinter` открывает пробное окно и подтверждает наличие Tk.

```bash
uv sync --frozen
```

Для демо запустите сервер в Linux-ВМ Docker Desktop на macOS. Используйте
mock-стек с `MOCK_SCRIPT_PATH=/mock-scripts/baf-smoke/playlist.json` в `.env`.
Подготовьте отдельную копию фикстуры прямо на Mac. [Запуск сервера](../README.md#запуск-сервера)

```bash
demo_dir="$(mktemp -d)"
cp -R baf/B1-read/B1.1-service-port/fixture/. "$demo_dir/"
printf '%s\n' "$demo_dir"
.venv/bin/python -m client.gui
```

1. В окне введите `http://127.0.0.1:8080`, `CLIENT_TOKEN` из `.env` и профиль `mock`.
2. Выберите папку `$demo_dir`, «Чтение и запись» и нажмите «Подключить».
3. После сообщения о готовности `/work` отправьте `На каком порту слушает сервис? Запиши только число в файл answer.txt в корне рабочей папки.`
4. Дождитесь итога и прочитайте `cat "$demo_dir/answer.txt"` на Mac. Ожидаемое значение `8137`.
5. Нажмите «Закрыть сессию».

Окно показывает события инструментов и ход выполнения. «Отменить запуск»
останавливает turn, «Возобновить поток» дочитывает события после обрыва HTTP.
[Воспроизведение отмены и продолжения чата](../docs/adr/0006-mounted-client-runtime.md#воспроизведение)

## Headless / CLI-режим

Передайте токен через переменную окружения `CLIENT_TOKEN`. На том же стеке
повторите сценарий с новой копией фикстуры.

```bash
demo_dir="$(mktemp -d)"
cp -R baf/B1-read/B1.1-service-port/fixture/. "$demo_dir/"
.venv/bin/python -m client --gateway http://127.0.0.1:8080 \
  --directory "$demo_dir" --mode rw --profile mock --task-id B1.1 \
  --prompt 'На каком порту слушает сервис? Запиши только число в файл answer.txt в корне рабочей папки.'
cat "$demo_dir/answer.txt"
```

CLI печатает NDJSON и закрывает сессию. В клиентской папке остаются изменения.
GUI, CLI и раннер БАФ используют один модуль соединения и экспорта. [Клиент v1](session.py)

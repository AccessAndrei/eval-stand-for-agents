VENV ?= .venv
DOCKER_PLATFORM ?= $(if $(filter arm64 aarch64,$(shell uname -m)),linux/arm64,linux/amd64)
export DOCKER_DEFAULT_PLATFORM = $(DOCKER_PLATFORM)
export COMPOSE_PARALLEL_LIMIT = 1
comma := ,

.PHONY: lint format format-check check pre-commit
lint:
	$(VENV)/bin/ruff check .

format:
	$(VENV)/bin/ruff check --fix .
	$(VENV)/bin/ruff format .

format-check:
	$(VENV)/bin/ruff format --check .

check: lint format-check

pre-commit:
	$(VENV)/bin/pre-commit run --all-files

.PHONY: preflight up down test-ci test-ui test-infra baf-smoke baf bench-fs bench-sandbox
baf: export BAF_DATASET := $(value DATASET)
baf: export BAF_PROFILE := $(value PROFILE)
baf:
	@if [ -z "$$BAF_DATASET" ] || [ -z "$$BAF_PROFILE" ]; then \
		echo "Укажите DATASET и PROFILE" >&2; exit 2; \
	fi
	$(VENV)/bin/python -m baf.runner --dataset "$$BAF_DATASET" --profile "$$BAF_PROFILE"

preflight:
	$(VENV)/bin/python -m scripts.preflight

# Compose читает настройки из примера, затем из локальной .env.
up down _build-stack: export COMPOSE_ENV_FILES ?= .env.example$(if $(wildcard .env),$(comma).env)

up: _build-stack
	docker compose up --no-build --pull never -d --wait --wait-timeout 360

.PHONY: _build-stack
_build-stack:
	$(VENV)/bin/python -m scripts.preflight --before-build
	@running="$$(docker compose ps --status running --services)" || exit $$?; \
	if test -n "$$running"; then \
		echo "Перед сборкой остановите стек: тяжёлая сборка и прогоны выполняются по очереди" >&2; \
		exit 2; \
	fi
	@builder=eval-stand-compose; \
	build_status=0; docker compose build --builder "$$builder" || build_status=$$?; \
	stop_status=0; docker buildx stop "$$builder" || stop_status=$$?; \
	if [ "$$build_status" -ne 0 ]; then exit "$$build_status"; fi; \
	exit "$$stop_status"

down:
	$(VENV)/bin/python -m scripts.shutdown --down

test-ci:
	$(VENV)/bin/python -m tests.infra.offline_suite

test-ui:
	$(VENV)/bin/python -m pytest --tb=short -q tests/ui/test_mounted_gui.py tests/ui/test_mounted_client.py

test-infra:
	$(VENV)/bin/python -m tests.infra.offline_suite --group infra

baf-smoke:
	$(VENV)/bin/python -m tests.infra.offline_suite --group smoke

bench-fs:
	$(VENV)/bin/python -m scripts.runtime_bench fs

bench-sandbox:
	$(VENV)/bin/python -m scripts.runtime_bench sandbox

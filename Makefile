VENV ?= .venv
MOCK_COMPOSE = docker compose -f docker-compose.yml -f docker/compose.mock.yml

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

.PHONY: preflight test-images test-ci test-ui test-infra baf baf-campaign baf-smoke bench-fs bench-sandbox
preflight:
	$(VENV)/bin/python -m scripts.preflight

test-images: export COMPOSE_PROJECT_NAME ?= eval-stand-test
test-images: export COMPOSE_DISABLE_ENV_FILE = 1
test-images: export COMPOSE_ENV_FILES = /dev/null
test-images: export COMPOSE_PARALLEL_LIMIT = 1
test-images:
	$(MOCK_COMPOSE) build

test-ci:
	$(VENV)/bin/python -m tests.infra.offline_suite

test-ui:
	$(VENV)/bin/python -m pytest --tb=short -q tests/ui/test_mounted_gui.py tests/ui/test_mounted_client.py

test-infra:
	$(VENV)/bin/python -m tests.infra.offline_suite --group infra

baf: export PAIR := $(PAIR)
baf: export PLAN := $(PLAN)
baf: export OUTPUT := $(OUTPUT)
baf:
	@: "$${PAIR:?Укажите PAIR=<харнес>+<модель>}" "$${PLAN:?Укажите PLAN=<файл плана>}" "$${OUTPUT:?Укажите OUTPUT=<каталог результатов>}"
	$(VENV)/bin/python -m baf.runner.campaign run "$$PLAN" "$$OUTPUT" --pair "$$PAIR" --jsonl

BAF_JOBS ?= 4
baf-campaign: export PLAN := $(if $(PLAN),$(PLAN),baf/PLAN.json)
baf-campaign: export OUTPUT := $(OUTPUT)
baf-campaign: export COMPOSE_FILE := docker-compose.yml:docker/compose.live.yml:docker/compose.baf.yml
baf-campaign: export MOUNTED_SESSION_SLOTS := $(BAF_JOBS)
baf-campaign: export SANDBOX_NANO_CPUS := 500000000
baf-campaign: export HARNESS_MEMORY_BYTES := 1610612736
baf-campaign: export HARNESS_TMPFS_BYTES := 64000000
baf-campaign:
	@: "$${OUTPUT:?Укажите OUTPUT=<каталог результатов>}"
	test -r "$$PLAN"
	docker compose up --build --wait
	$(VENV)/bin/python -m scripts.campaign_environment "$$PLAN" "$$OUTPUT/environment.json" --slots "$$MOUNTED_SESSION_SLOTS"
	$(VENV)/bin/python -m baf.runner.campaign run "$$PLAN" "$$OUTPUT" --environment "$$OUTPUT/environment.json" --scope all --repeats 3 --jobs "$$MOUNTED_SESSION_SLOTS" --technical-retries 2 --attempt-timeout 600 --jsonl

baf-smoke:
	$(VENV)/bin/python -m tests.infra.offline_suite --group smoke

bench-fs:
	$(VENV)/bin/python -m scripts.runtime_bench fs

bench-sandbox:
	$(VENV)/bin/python -m scripts.runtime_bench sandbox

ENV_FILE ?= .env-test

init:
	uv sync --all-extras --no-install-project

test:
	pytest --envfile $(ENV_FILE)

test-infra-up:
	docker compose --env-file $(ENV_FILE) -f tests/docker-compose.yaml up -d --wait

test-infra-down:
	docker compose --env-file $(ENV_FILE) -f tests/docker-compose.yaml down -v

test-integration:
	pytest --envfile $(ENV_FILE) -m integration --no-cov

test-integration-with-infra: test-infra-up test-integration test-infra-down

test-all: test test-integration-with-infra

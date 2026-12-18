ENV_FILE ?= .env-test

init:
	uv sync --all-extras --no-install-project

test:
	pytest --envfile $(ENV_FILE)

test-integration:
	docker compose --env-file $(ENV_FILE) -f tests/docker-compose.yaml up -d --wait
	pytest --envfile $(ENV_FILE) -m integration --no-cov; status=$$?; \
		docker compose --env-file $(ENV_FILE) -f tests/docker-compose.yaml down -v; exit $$status

test-all: test test-integration

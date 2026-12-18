init:
	uv sync --all-extras --no-install-project

test:
	pytest

test-integration:
	docker compose -f tests/docker-compose.yaml up -d --wait
	pytest -m integration --no-cov; status=$$?; docker compose -f tests/docker-compose.yaml down -v; exit $$status

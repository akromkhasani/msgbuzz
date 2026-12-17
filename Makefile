init:
	uv sync --all-extras --no-install-project

test:
	pytest

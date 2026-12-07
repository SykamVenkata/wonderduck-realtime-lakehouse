# RoboStream task runner for macOS and Linux (Windows: use .\tasks.ps1)
.PHONY: setup lint test up inspect logs down clean

setup:
	python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt && .venv/bin/pre-commit install

lint:
	.venv/bin/pre-commit run --all-files

test:
	.venv/bin/pytest

up:
	docker compose up -d --build

inspect:
	docker compose run --rm inspect

logs:
	docker compose logs -f spark

down:
	docker compose down

clean: down
	rm -rf data

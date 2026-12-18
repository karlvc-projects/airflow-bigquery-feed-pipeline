.PHONY: install test lint validate-sample airflow-up airflow-test

install:
	pip install -e ".[dev]"

test:
	pytest -q

lint:
	ruff check . && ruff format --check .

validate-sample:
	python -m feedpipe card_transactions sample_data/card_transactions_2026-12-01.csv
	-python -m feedpipe card_transactions sample_data/card_transactions_2026-12-02_drifted.csv

airflow-up:
	docker compose up

airflow-test:
	docker compose run --rm airflow bash -c "pip install -q pytest && pytest -q tests/test_dag_integrity.py"

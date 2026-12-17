.PHONY: install test lint
install:
	pip install -e ".[dev]" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt
test:
	pytest
lint:
	ruff check .

.PHONY: install test lint data run clean

install:
	pip install -e ".[dev]"

test:
	pytest --cov=customer360 --cov-report=term-missing

lint:
	ruff check src tests notebooks

data:
	python -m customer360.datagen --out data/raw --customers 500 --seed 42

run:
	python -m customer360.pipeline --raw data/raw --out data/output --run-date 2026-12-01

clean:
	rm -rf data/output spark-warehouse .pytest_cache .coverage

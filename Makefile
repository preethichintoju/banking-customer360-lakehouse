.PHONY: install test lint data run clean

install:
	pip install -e ".[dev]"

test:
	pytest --cov=customer360 --cov-report=term-missing

lint:
	ruff check src tests notebooks

data:
	python -m customer360.datagen --out data/raw/batch1 --customers 500 --seed 42 --batch 1
	python -m customer360.datagen --out data/raw/batch2 --customers 500 --seed 42 --batch 2

# Needs CUSTOMER360_SALT in the environment.
run:
	python -m customer360.pipeline --raw data/raw/batch1 --out data/output --run-date 2026-12-01
	python -m customer360.pipeline --raw data/raw/batch2 --out data/output --run-date 2026-12-16

clean:
	rm -rf data/output spark-warehouse .pytest_cache .coverage

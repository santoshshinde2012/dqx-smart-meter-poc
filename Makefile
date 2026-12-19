# Local development commands. Java 17+ is required for PySpark.
PYTHON ?= .venv/bin/python
export PYSPARK_PYTHON := $(abspath $(PYTHON))
export PYSPARK_DRIVER_PYTHON := $(abspath $(PYTHON))

.PHONY: setup run test lint format check clean

setup:
	uv venv --python 3.12 .venv
	uv pip install --python $(PYTHON) -e ".[dev]"

test:
	$(PYTHON) -m pytest -q

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format:
	$(PYTHON) -m ruff format .
	$(PYTHON) -m ruff check --fix .

run:
	PYTHONPATH=src $(PYTHON) -m dqx_smart_meter.cli --output output

check: lint test run

clean:
	rm -rf output data spark-warehouse metastore_db derby.log

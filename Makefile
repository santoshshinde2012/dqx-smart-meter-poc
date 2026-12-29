# Local development commands. Use JDK 17 with the pinned PySpark 3.5.10.
PYTHON ?= .venv/bin/python
export PYSPARK_PYTHON := $(abspath $(PYTHON))
export PYSPARK_DRIVER_PYTHON := $(abspath $(PYTHON))

.PHONY: setup run benchmark test lint format check all clean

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

benchmark:
	PYTHONPATH=src $(PYTHON) scripts/run_all.py --output output --tiers 5000,25000,50000

all:
	PYTHONPATH=src $(PYTHON) scripts/run_all.py --output output

check: lint test run

clean:
	rm -rf output data spark-warehouse metastore_db derby.log .pytest_cache .ruff_cache

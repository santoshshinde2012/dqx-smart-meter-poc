# Smart Meter Quality Gate with Databricks Labs DQX

[![Buy Me A Coffee](https://img.shields.io/badge/Buy%20Me%20A%20Coffee-support-yellow?logo=buy-me-a-coffee)](https://buymeacoffee.com/santoshshin)

A small, end-to-end data quality gate for household smart meter readings, built with **Databricks Labs DQX** and PySpark.

## The problem

Smart meters send a reading every 15 minutes. Some readings arrive broken: the meter ID is missing, the energy use is negative or impossibly high, the voltage is out of range, the tariff or zone is unknown, the timestamp is in the future, or the same reading arrives twice. If these rows reach reports, totals and alerts are wrong, and nobody knows which rows caused it.

## What this project does

1. Builds a deterministic synthetic dataset of about 490 readings from 10 homes in 4 zones, with clean rows and a few realistic defects.
2. Loads simple quality rules from a YAML file (`config/smart_meter_checks.yml`).
3. Uses DQX to check every row and split the data:
   - **Silver**: valid readings. Rows that only break a `warn` rule stay here and are flagged.
   - **Quarantine**: broken readings, each with the exact DQX `_errors` details and readable `failure_reasons`.
4. Builds **gold** quality summaries: overall counts and rates, failures by rule, and quality by zone. These tables are ready for a dashboard.

```
bronze readings ──► DQX quality gate ──┬──► silver_valid_readings   (clean, warnings flagged)
   (synthetic)      (YAML rules)       ├──► quarantine_readings     (broken rows + reasons)
                                       └──► gold_quality_summary   (counts, pass rate,
                                            gold_quality_by_rule    failures by rule,
                                            gold_quality_by_zone    quality by zone)
```

## Quality rules

| Rule | Check | Level | Meaning |
| --- | --- | --- | --- |
| `meter_id_is_present` | `is_not_null` | error | Meter ID must exist |
| `reading_ts_is_present` | `is_not_null` | error | Timestamp must exist |
| `kwh_used_is_present` | `is_not_null` | error | Energy use must exist |
| `kwh_used_is_not_negative` | `is_not_less_than` 0 | error | Energy use cannot be negative |
| `kwh_used_has_no_spike` | `is_not_greater_than` 50 | error | More than 50 kWh in 15 minutes is impossible |
| `voltage_is_in_range` | `is_in_range` 200 to 260 | error | Voltage must be realistic |
| `tariff_plan_is_known` | `is_not_null_and_is_in_list` | error | Tariff must be a known plan |
| `zone_is_known` | `is_not_null_and_is_in_list` | error | Zone must be a known zone |
| `reading_ts_is_not_in_future` | `is_not_in_future` | error | Timestamp cannot be in the future |
| `reading_is_not_duplicate` | `is_unique` on meter + time | error | One reading per meter and time |
| `kwh_used_is_typical_for_home` | `sql_expression` <= 5 | warn | High but possible use, worth a look |
| `voltage_is_near_nominal` | `sql_expression` 216 to 244 | warn | Voltage drifting, still valid |

`error` rows go to quarantine. `warn` rows stay in silver and are flagged in `warning_rules`.

## Quick start (local)

You need Python 3.10 to 3.12 and Java 17 or newer.

```bash
make setup      # creates .venv and installs the project with dev tools
make run        # runs the full quality gate and writes Parquet tables to output/
make test       # runs pytest
make lint       # runs ruff check and ruff format --check
```

Without `make` and `uv`:

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
PYTHONPATH=src .venv/bin/python -m dqx_smart_meter.cli
.venv/bin/python -m pytest -q
```

The local runner prints a report like this:

```
Input rows:        488
Valid (silver):    427
Quarantined:       61
Rows with warning: 35
Pass rate:         87.50%
Quarantine rate:   12.50%
```

Local runs use a mock workspace client, which is the approach the DQX maintainers suggest for local testing. See the license note below.

## Run on Databricks Free Edition

The notebook `notebooks/run_smart_meter_gate.py` runs the same pipeline on serverless compute and writes Delta tables to `workspace.dqx_smart_meter_poc`.

With the Databricks CLI configured for your workspace:

```bash
databricks/run_on_free_edition.sh <profile>
```

The script uploads the project to your workspace folder and submits the notebook as a one-time serverless run. You can also import the notebook by hand and run it.

Output tables in `workspace.dqx_smart_meter_poc`:

| Table | Layer | Content |
| --- | --- | --- |
| `bronze_meter_readings` | Bronze | Synthetic input readings |
| `silver_valid_readings` | Silver | Valid readings with DQX `_warnings` and `warning_rules` |
| `quarantine_readings` | Quarantine | Broken readings with `_errors`, `failure_reasons` and `failed_rules` |
| `gold_quality_summary` | Gold | Input, valid, quarantined and warning counts, pass rate, quarantine rate |
| `gold_quality_by_rule` | Gold | Failed rows per rule and criticality |
| `gold_quality_by_zone` | Gold | Input, valid, quarantined, warnings and pass rate per zone |

The three gold tables can be used directly as sources for a dashboard.

## Project layout

```
config/smart_meter_checks.yml     declarative DQX rules
src/dqx_smart_meter/
  domain/models.py                immutable domain models
  domain/ports.py                 small Protocol interfaces
  data/generator.py               synthetic readings and reading sources
  rules/loader.py                 YAML rule loader and validator
  engine/dqx_engine.py            DQX engine adapter and split
  metrics/summary.py              gold summary aggregator
  storage/sinks.py                Parquet and catalog table sinks
  pipeline.py                     orchestrator
  container.py                    composition root
  reporting.py                    text report
  cli.py                          local entrypoint
notebooks/run_smart_meter_gate.py Databricks notebook entrypoint
databricks/run_on_free_edition.sh upload and run on Databricks
tests/                            unit and end-to-end tests
```

## How SOLID principles are applied

| Principle | Where |
| --- | --- |
| Single Responsibility | Each module has one job: models (`domain`), data generation (`data`), rule loading (`rules`), DQX execution (`engine`), summary math (`metrics`), writing outputs (`storage`), wiring (`container`), and the thin `cli`. |
| Open/Closed | A new rule is added by editing the YAML file only. A new destination, such as another file format, is added as a new `TableSink` class. The pipeline does not change in either case. |
| Liskov Substitution | `ParquetTableSink` and `SparkTableSink` can replace each other, and every `ReadingSource` (synthetic, Parquet, table) returns a readings DataFrame with the same columns. |
| Interface Segregation | The interfaces in `domain/ports.py` are small and focused: `ReadingSource`, `RuleRepository`, `QualityGateEngine`, `GateResult`, `SummaryAggregator`, `TableSink`. |
| Dependency Inversion | `QualityGatePipeline` depends only on those interfaces. `container.py` chooses and injects the concrete classes. |

## Budget and compute needs

| Option | What you need | Cost |
| --- | --- | --- |
| Local PySpark dev and test | Python 3.10 to 3.12, Java 17+, about 2 GB of memory | Free |
| Databricks Free Edition | Serverless compute, Delta tables in `workspace.dqx_smart_meter_poc`, optional dashboard | Free within Free Edition limits |

License note: `databricks-labs-dqx` is published under the Databricks License, which is intended for use on Databricks; local runs here are only for development and testing.

## Support

If this project helps you, you can support the work on [Buy Me a Coffee](https://buymeacoffee.com/santoshshin).

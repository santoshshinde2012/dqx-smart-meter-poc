# Smart Meter Quality Gate with Databricks Labs DQX

[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20Me%20a%20Coffee-Support-FFDD00?logo=buy-me-a-coffee&logoColor=black)](https://buymeacoffee.com/santoshshin)
[![Python](https://img.shields.io/badge/Python-3.10%20to%203.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![DQX](https://img.shields.io/badge/Databricks%20Labs%20DQX-0.17.2-FF3621)](https://github.com/databrickslabs/dqx)
[![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)

A small, end-to-end data quality gate for household smart meter readings, built with **Databricks Labs DQX** and PySpark, that runs fully locally with one command and also runs on Databricks Free Edition.

## The Problem

Smart meters send a reading every 15 minutes. Some readings arrive broken: the meter ID is missing, the energy use is negative or impossibly high, the voltage is out of range, the tariff or zone is unknown, the timestamp is in the future, or the same reading arrives twice.

If these rows reach reports, totals and alerts are wrong, and nobody knows which rows caused it. A quality gate fixes this in a simple way:

- Bad rows are kept out of the clean table, not silently dropped.
- Every quarantined row says exactly which rule it broke and why.
- Summary tables show how much data passed and which rules fail most, so problems are easy to spot and fix at the source.

---

## Architecture

```mermaid
flowchart LR
    B["Bronze<br/>Smart meter readings<br/>(synthetic)"] --> R["DQX declarative rules<br/>config/smart_meter_checks.yml"]
    R --> G{"DQX quality gate"}
    G -->|"passes all error rules"| S["Silver<br/>silver_valid_readings<br/>warnings flagged"]
    G -->|"breaks an error rule"| Q["Quarantine<br/>quarantine_readings<br/>_errors + failure_reasons"]
    S --> GOLD["Gold quality summaries<br/>gold_quality_summary<br/>gold_quality_by_rule<br/>gold_quality_by_zone"]
    Q --> GOLD
```

---

## Prerequisites and Local Setup

| Requirement | Needed for | Notes |
| --- | --- | --- |
| Python 3.10, 3.11, or 3.12 | Everything | DQX 0.17.2 and PySpark 3.5 do not support Python 3.13 here (`requires-python = ">=3.10,<3.13"`) |
| Java 17 or newer | PySpark | Set `JAVA_HOME` if `java` is not on your `PATH` |
| [uv](https://docs.astral.sh/uv/) | `make setup` | Or use plain `python3 -m venv` and `pip` (see below) |
| make | Convenience targets | Every target also has a direct command listed below |
| Databricks CLI | Optional | Only for the Databricks Free Edition run |

From a fresh clone:

```bash
git clone https://github.com/santoshshinde2012/dqx-smart-meter-poc.git
cd dqx-smart-meter-poc
make setup      # creates .venv with Python 3.12 and installs the project with dev tools
```

Without `make` and `uv`:

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
```

---

## Run End to End Locally

One command runs the synthetic smart meter generation, the 13-rule Bronze/Silver/Quarantine gate, the 5k/25k/50k overhead benchmark, the `DQProfiler` + `DQGenerator` demo, and the null-spike, cross-column, and schema-drift stress tests in a single local `SparkSession`:

```bash
make all
# same as: PYTHONPATH=src .venv/bin/python scripts/run_all.py --output output
```

Verified summary output (exit code `0`):

```text
================================================================
Databricks Labs DQX Smart Meter Gate — End-to-End Summary [PASS]
================================================================
  Core 13-rule gate    : 488 in -> 427 valid / 61 quarantined (35 warnings)
  Scale overhead tiers : 3 tiers benchmarked
  DQProfiler demo      : 11 generated rules -> 97.4% unreviewed quarantine
  Null-spike stress    : 100/100 quarantined
  Cross-column stress  : 20/20 quarantined
  Schema drift guard   : PASS
  Elapsed time         : 21.68s
  Deep experiments JSON: output/deep_experiments.json
================================================================
```

Elapsed time varies by machine.

### Individual steps

| Command | Direct equivalent | What it does |
| --- | --- | --- |
| `make run` | `PYTHONPATH=src .venv/bin/python -m dqx_smart_meter.cli --output output` | Runs the core quality gate and writes six Parquet tables to `output/` |
| `make benchmark` | `PYTHONPATH=src .venv/bin/python scripts/run_all.py --output output --tiers 5000,25000,50000` | Runs the full end-to-end suite, including the 5k/25k/50k overhead benchmark and stress tests |
| `make test` | `.venv/bin/python -m pytest -q` | Test suite (33 tests) |
| `make lint` | `ruff check .` and `ruff format --check .` | Lint and format check |
| `make check` | lint + test + run | Local quality check before sharing changes |
| `make clean` | `rm -rf output data spark-warehouse metastore_db derby.log ...` | Removes generated tables and tool caches |

The core gate prints a report like this:

```text
Input rows:        488
Valid (silver):    427
Quarantined:       61
Rows with warning: 35
Pass rate:         87.50%
Quarantine rate:   12.50%
```

Local runs use a mock workspace client, which is the approach the DQX maintainers suggest for local testing. See the license note below.

### Databricks Free Edition run

The notebook `notebooks/run_smart_meter_gate.py` runs the same pipeline on serverless compute and writes Delta tables to `workspace.dqx_smart_meter_poc`.

With the Databricks CLI configured for your workspace:

```bash
databricks/run_on_free_edition.sh <profile>
```

The script uploads the project to your workspace folder and submits the notebook as a one-time serverless run. You can also import the notebook by hand and run it.

| Table | Layer | Content |
| --- | --- | --- |
| `bronze_meter_readings` | Bronze | Synthetic input readings |
| `silver_valid_readings` | Silver | Valid readings with DQX `_warnings` and `warning_rules` |
| `quarantine_readings` | Quarantine | Broken readings with `_errors`, `failure_reasons` and `failed_rules` |
| `gold_quality_summary` | Gold | Input, valid, quarantined and warning counts, pass rate, quarantine rate |
| `gold_quality_by_rule` | Gold | Failed rows per rule and criticality |
| `gold_quality_by_zone` | Gold | Input, valid, quarantined, warnings and pass rate per zone |

---

## Live Databricks Free Edition snapshots

The pipeline ran on serverless compute in Databricks Free Edition and wrote six Delta tables to `workspace.dqx_smart_meter_poc`.

**Catalog Explorer: the six tables created by the quality gate**

![Catalog Explorer showing the six smart meter quality gate tables](docs/images/01-catalog-tables.png)

The schema holds the bronze input, the silver valid readings, the quarantine table and the three gold summary tables.

**Quarantine table: every broken row with its failure reasons**

![SQL Editor query on quarantine_readings showing failed rules and failure reasons](docs/images/02-quarantine-errors.png)

Rows 1 to 6 have no meter ID. Other rows show an unknown zone, a negative energy use, a voltage out of range, a duplicate reading, and a timestamp in the future. Each row keeps the failed rule names and a readable reason.

**Gold quality by rule: how many rows failed each rule**

![SQL Editor query on gold_quality_by_rule ordered by failed rows](docs/images/03-gold-quality-summary.png)

Warning rules (`kwh_used_is_typical_for_home`, `voltage_is_near_nominal`) flag rows that stay in silver. Error rules, such as duplicate readings and voltage out of range, send rows to quarantine.

**Multi-scale overhead: plain PySpark ingest vs the 13-rule DQX gate (5k / 25k / 50k rows)**

![Local terminal output of the 5,000, 25,000 and 50,000 row scale benchmark comparing plain PySpark ingest with the 13-rule DQX quarantine gate](docs/images/04-multi-scale-overhead.png)

Live local `python scripts/run_all.py --scale-benchmark` output. Across **5,000**, **25,000**, and **50,000** rows, the 13-rule DQX gate takes **1,219.7 ms**, **1,271.9 ms**, and **1,392.0 ms**, so its fixed rule-planning and split overhead is spread over more rows as the batch grows. DQX throughput rises from **4,099 rows/s** at 5,000 rows to **35,921 rows/s** at 50,000 rows, about **8.8x**. Valid / quarantined counts stay at the expected 90% / 10% split (**4,500 / 500**, **22,500 / 2,500**, **45,000 / 5,000**).

**Profiler rules and edge-case stress suite**

![Local terminal output of the DQProfiler and DQGenerator unreviewed-rule experiment and the null-spike, cross-column and schema-drift stress suite](docs/images/05-profiler-and-stress-suite.png)

Live local `python scripts/run_all.py --profiler-and-stress` output. `DQProfiler` profiles **1,000** rows and `DQGenerator` creates **11** candidate rules with tight inferred bounds. Applied without review, those rules falsely quarantine **974 / 1,000 (97.4%)** clean rows, so only **26 / 1,000** pass. This shows profiler output needs human review before it is enforced. The hand-curated 13-rule gate passes every stress test: **100 / 100** null rows are quarantined in the 50% null-spike surge, **20 / 20** cross-column outage violations (`kwh > 0` and `voltage = 0`) are quarantined, and an unexpected `firmware_version` column from upstream schema drift is preserved in silver.

---

## Verified Run Results

The local PySpark run and the Databricks Free Edition run produced identical counts.

| Measure | Rows | Share of input |
| --- | --- | --- |
| Input readings (bronze) | 488 | 100.00% |
| Valid readings (silver) | 427 | 87.50% pass rate |
| Quarantined readings | 61 | 12.50% quarantine rate |
| Rows with a warning (kept in silver) | 35 | 7.17% |

Failures by rule (`gold_quality_by_rule`):

| Rule | Level | Failed rows |
| --- | --- | --- |
| `reading_is_not_duplicate` | error | 16 |
| `voltage_is_in_range` | error | 8 |
| `meter_id_is_present` | error | 6 |
| `tariff_plan_is_known` | error | 6 |
| `kwh_used_is_not_negative` | error | 6 |
| `zone_is_known` | error | 5 |
| `reading_ts_is_present` | error | 5 |
| `kwh_used_has_no_spike` | error | 5 |
| `reading_ts_is_not_in_future` | error | 4 |
| `kwh_used_is_typical_for_home` | warn | 19 |
| `voltage_is_near_nominal` | warn | 16 |

One row can break more than one rule, so rule counts can add up to more than the 61 quarantined rows.

Quality by zone (`gold_quality_by_zone`):

| Zone | Input | Valid | Quarantined | Warnings | Pass rate |
| --- | --- | --- | --- | --- | --- |
| north | 144 | 129 | 15 | 9 | 89.58% |
| south | 146 | 124 | 22 | 12 | 84.93% |
| east | 98 | 84 | 14 | 6 | 85.71% |
| west | 95 | 90 | 5 | 8 | 94.74% |
| unknown | 3 | 0 | 3 | 0 | 0.00% |
| central | 2 | 0 | 2 | 0 | 0.00% |

---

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

---

## Verified Local Benchmarks and Trade-Offs

All numbers below come from live local PySpark runs against `databricks-labs-dqx==0.17.2` using 13 active rules (12 YAML checks including `is_unique`, plus 1 custom cross-column `sql_expression` rule) with serverless-safe execution (no `.cache()`). Row counts are stable across runs. Millisecond timings and throughput change from run to run and from machine to machine, so treat them as indicative.

### Plain PySpark vs DQX Quarantine Split Overhead

| Scale Tier | Valid / Quarantined / Warn | DQX Gate Time vs Plain PySpark |
| --- | --- | --- |
| 5,000 rows | 4,500 / 500 / 200 | DQX adds roughly 1 second of fixed rule-planning and split work |
| 25,000 rows | 22,500 / 2,500 / 1,000 | DQX wall-clock time stays close to the 5,000-row run |
| 50,000 rows | 45,000 / 5,000 / 2,000 | DQX wall-clock time stays close to the 5,000-row run |

### DQProfiler Discovery & Edge-Case Stress Results

| Experiment | Verified Outcome |
| --- | --- |
| `DQProfiler` + `DQGenerator` unreviewed rules | Profiled 1,000 clean baseline readings and generated 11 candidate rules. Applied unreviewed to 1,000 realistic readings, **974/1,000 (97.4%)** were quarantined because tight inferred `is_in_range` / `is_in_list` bounds over-fit the sample — proving profiler rules require human review before production rollout. |
| 50% null-spike resilience | 100/100 rows with null `meter_id` or `kwh_used` quarantined cleanly out of 200 rows. |
| Custom cross-column rule (`prepaid_low_voltage_load_guard`) | 20/20 injected prepaid brownout load violations quarantined cleanly. |
| Bronze schema drift | Unexpected `firmware_version` column passed through to `silver` without breaking any DQX check. |

### Architectural Trade-Offs

- **DQX vs Lakeflow Expectations vs Great Expectations / Soda / Deequ:** DQX attaches row-level `_errors` and `_warnings` structs and splits bad rows into a quarantine DataFrame in one PySpark pass (batch, Structured Streaming, or Lakeflow). Lakeflow Expectations are simpler for single-pipeline SQL constraints but lack built-in row-level reason structs; Great Expectations and Soda add broader cross-warehouse connectors at the cost of extra orchestration outside Spark.
- **Fixed plan overhead amortizes at scale:** Across a 10× row increase (5k -> 50k), DQX wall-clock time stays nearly constant (~1.53 s), so DQX throughput rises roughly in step with the row count (about 9× to 11× from 5k to 50k rows across local runs).

---

## SOLID Architecture

| Principle | Where |
| --- | --- |
| Single Responsibility | Each module has one job: `domain/models.py` (immutable models), `data/generator.py` (synthetic readings), `rules/loader.py` (YAML rule loading and validation), `engine/dqx_engine.py` (DQX execution and split), `metrics/summary.py` (gold summary math), `storage/sinks.py` (writing outputs), `container.py` (wiring), and a thin `cli.py`. |
| Open/Closed | A new rule is added by editing `config/smart_meter_checks.yml` only. A new destination, such as another file format, is added as a new `TableSink` class in `storage/sinks.py`. `pipeline.py` does not change in either case. |
| Liskov Substitution | `ParquetTableSink` and `SparkTableSink` can replace each other, and every `ReadingSource` (synthetic, Parquet, table) returns a readings DataFrame with the same columns. |
| Interface Segregation | The interfaces in `domain/ports.py` are small and focused: `ReadingSource`, `RuleRepository`, `QualityGateEngine`, `GateResult`, `SummaryAggregator`, `TableSink`. |
| Dependency Inversion | `QualityGatePipeline` in `pipeline.py` depends only on those interfaces. `container.py` chooses and injects the concrete classes. |

---

## Budget and Compute Requirements

| Option | What you need | Cost |
| --- | --- | --- |
| Local PySpark dev and test | Python 3.10 to 3.12, Java 17+, about 2 GB of memory | Free |
| Databricks Free Edition | Serverless compute, Delta tables in `workspace.dqx_smart_meter_poc`, optional dashboard | Free within Free Edition limits |

License note: `databricks-labs-dqx` is published under the Databricks License, which is intended for use on Databricks; local runs here are only for development and testing.

---

## Repository Structure

```text
.
├── .github/FUNDING.yml              GitHub Sponsors and Buy Me a Coffee links
├── .gitignore                       Ignored local environments, outputs, and caches
├── README.md                        This guide
├── Makefile                         Local setup, run, benchmark, test, and clean targets
├── pyproject.toml                   Project metadata and dependencies
├── config/
│   └── smart_meter_checks.yml       Declarative DQX rules
├── scripts/
│   └── run_all.py                   Single-command end-to-end runner
├── src/dqx_smart_meter/
│   ├── cli.py                       Local entry point
│   ├── container.py                 Composition root
│   ├── e2e.py                       End-to-end orchestration and summary
│   ├── pipeline.py                  Quality gate orchestrator
│   ├── reporting.py                 Text report
│   ├── benchmarks/                  Scale, profiler, and stress experiments
│   ├── data/                        Synthetic readings and reading sources
│   ├── domain/                      Immutable models and Protocol interfaces
│   ├── engine/                      DQX engine adapter and split
│   ├── metrics/                     Gold summary aggregator
│   ├── rules/                       YAML rule loader and validator
│   └── storage/                     Parquet and catalog table sinks
├── notebooks/
│   └── run_smart_meter_gate.py      Databricks notebook entry point
├── databricks/
│   └── run_on_free_edition.sh       Upload and run on Databricks Free Edition
├── docs/images/                     Three Databricks Free Edition snapshots and two local experiment snapshots
│   ├── 01-catalog-tables.png
│   ├── 02-quarantine-errors.png
│   ├── 03-gold-quality-summary.png
│   ├── 04-multi-scale-overhead.png
│   └── 05-profiler-and-stress-suite.png
└── tests/                           Unit, pipeline, and scale experiment tests
```

---

## Local Troubleshooting and Cleanup

| Issue | What to do |
| --- | --- |
| Start from a clean state | `make clean` removes `output/`, Spark warehouse folders, Derby metadata, and caches |
| `JAVA_HOME is not set` or Spark cannot find Java | Install Java 17 or newer and run `export JAVA_HOME=/path/to/jdk` |
| Install fails on the Python version | Use Python 3.10 to 3.12; Python 3.13 is outside the supported range |
| `ModuleNotFoundError: dqx_smart_meter` | Prefix direct commands with `PYTHONPATH=src`, or run `make setup` so the package is installed |
| Spark prints hostname or native-hadoop warnings | These warnings are harmless for local runs |
| Port already in use by the Spark UI | The end-to-end runner disables the Spark UI; for other runs set `SPARK_LOCAL_IP=127.0.0.1` |

---

## Support

If this project helps you, you can support the work on [Buy Me a Coffee](https://buymeacoffee.com/santoshshin) or through [GitHub Sponsors](https://github.com/sponsors/santoshshinde2012).

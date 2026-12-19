# Databricks notebook source
# MAGIC %md
# MAGIC # Smart meter quality gate with Databricks Labs DQX
# MAGIC Runs the same pipeline as the local runner and writes Delta tables to
# MAGIC `workspace.dqx_smart_meter_poc`: bronze, silver (valid), quarantine with
# MAGIC failure reasons, and gold quality summaries for a dashboard.

# COMMAND ----------

# MAGIC %pip install databricks-labs-dqx==0.17.2

# COMMAND ----------

dbutils.library.restartPython()  # noqa: F821

# COMMAND ----------

import sys
from pathlib import Path

# Locate the project root (the folder that holds src/ and config/).
notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa: F821
)
project_root = Path("/Workspace") / Path(notebook_path).parent.parent.relative_to("/")
sys.path.insert(0, str(project_root / "src"))

from dqx_smart_meter.container import PipelineSettings, build_pipeline  # noqa: E402
from dqx_smart_meter.reporting import format_report  # noqa: E402

CATALOG = "workspace"
SCHEMA = "dqx_smart_meter_poc"

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")  # noqa: F821

settings = PipelineSettings(
    rules_path=project_root / "config" / "smart_meter_checks.yml",
    sink_kind="table",
    target_namespace=f"{CATALOG}.{SCHEMA}",
    on_databricks=True,
)
outcome = build_pipeline(spark, settings).run()  # noqa: F821
print(format_report(outcome))

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.quarantine_readings"))  # noqa: F821

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.gold_quality_by_rule"))  # noqa: F821

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.gold_quality_by_zone"))  # noqa: F821

# COMMAND ----------

# Return the text report so a job run can show it in its output.
dbutils.notebook.exit(format_report(outcome))  # noqa: F821

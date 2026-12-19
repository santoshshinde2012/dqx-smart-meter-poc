"""Table sink implementations.

A new destination only needs a new class that follows the ``TableSink``
contract; the pipeline itself does not change (Open/Closed).
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


class ParquetTableSink:
    """Writes each table as a Parquet folder under a local output directory."""

    def __init__(self, output_dir: str | Path) -> None:
        self._output_dir = Path(output_dir)

    def write(self, frame: DataFrame, table_name: str) -> str:
        """Overwrite ``<output_dir>/<table_name>`` with the frame."""
        target = self._output_dir / table_name
        frame.write.mode("overwrite").parquet(str(target))
        return str(target)


class SparkTableSink:
    """Writes each table as a managed Spark or Unity Catalog table.

    Used on Databricks, where tables are Delta tables in Unity Catalog.
    """

    def __init__(self, spark: SparkSession, namespace: str, table_format: str | None = None) -> None:
        if not namespace:
            raise ValueError("namespace must not be empty")
        self._spark = spark
        self._namespace = namespace.rstrip(".")
        self._format = table_format

    def full_name(self, table_name: str) -> str:
        """Return the fully qualified table name."""
        return f"{self._namespace}.{table_name}"

    def write(self, frame: DataFrame, table_name: str) -> str:
        """Overwrite the managed table with the frame."""
        name = self.full_name(table_name)
        writer = frame.write.mode("overwrite").option("overwriteSchema", "true")
        if self._format:
            writer = writer.format(self._format)
        writer.saveAsTable(name)
        return name

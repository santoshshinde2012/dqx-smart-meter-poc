"""Adapter around the Databricks Labs DQX engine."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dqx_smart_meter.domain.models import QualityRuleSpec
from dqx_smart_meter.rules.loader import to_dqx_checks

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

ERRORS_COLUMN = "_errors"
WARNINGS_COLUMN = "_warnings"
FAILURE_REASONS_COLUMN = "failure_reasons"
FAILED_RULES_COLUMN = "failed_rules"
WARNING_RULES_COLUMN = "warning_rules"

WorkspaceClientFactory = Callable[[], "WorkspaceClient"]


def local_workspace_client() -> Any:
    """Return a stand-in workspace client for local development and tests.

    DQX checks workspace connectivity when the engine is created. For local
    runs outside Databricks the check is satisfied with a mock client, which
    is the approach suggested by the DQX maintainers for local testing.
    """
    from unittest.mock import MagicMock

    return MagicMock()


def databricks_workspace_client() -> Any:
    """Return the real workspace client available inside Databricks."""
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


@dataclass(frozen=True)
class DqxGateResult:
    """Split output of the DQX quality gate."""

    checked: DataFrame
    valid: DataFrame
    quarantined: DataFrame


class DqxQualityGateEngine:
    """A ``QualityGateEngine`` implemented with Databricks Labs DQX.

    DQX annotates every row with ``_errors`` and ``_warnings`` arrays.
    Rows with at least one error-level failure go to quarantine with the
    exact DQX reasons. All other rows, including rows that only carry
    warnings, go to the valid silver table with their warnings kept.
    """

    def __init__(
        self,
        spark: SparkSession,
        workspace_client_factory: WorkspaceClientFactory = local_workspace_client,
    ) -> None:
        from databricks.labs.dqx.engine import DQEngine

        self._engine = DQEngine(workspace_client_factory(), spark=spark)

    def apply(self, readings: DataFrame, rules: Sequence[QualityRuleSpec]) -> DqxGateResult:
        """Apply ``rules`` with DQX and split the rows."""
        checked = self._engine.apply_checks_by_metadata(readings, to_dqx_checks(rules))
        if isinstance(checked, tuple):  # only when a metrics observer is attached
            checked = checked[0]
        # No cache(): serverless compute does not support PERSIST TABLE.
        valid = checked.where(F.col(ERRORS_COLUMN).isNull()).drop(ERRORS_COLUMN)
        quarantined = checked.where(F.col(ERRORS_COLUMN).isNotNull()).select(
            "*",
            F.transform(F.col(ERRORS_COLUMN), lambda e: e["message"]).alias(FAILURE_REASONS_COLUMN),
            F.transform(F.col(ERRORS_COLUMN), lambda e: e["name"]).alias(FAILED_RULES_COLUMN),
        )
        valid = valid.withColumn(
            WARNING_RULES_COLUMN,
            F.coalesce(
                F.transform(F.col(WARNINGS_COLUMN), lambda w: w["name"]),
                F.array().cast("array<string>"),
            ),
        )
        return DqxGateResult(checked=checked, valid=valid, quarantined=quarantined)

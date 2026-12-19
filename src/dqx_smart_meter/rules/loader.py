"""Load declarative DQX rules from a YAML file and validate them."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml

from dqx_smart_meter.domain.models import Criticality, QualityRuleSpec


class RuleValidationError(ValueError):
    """Raised when the rules file is missing or contains an invalid rule."""


ChecksValidator = Callable[[list[dict[str, Any]]], Any]


def _dqx_validate(checks: list[dict[str, Any]]) -> Any:
    """Validate checks with DQX's own validator."""
    from databricks.labs.dqx.engine import DQEngine

    return DQEngine.validate_checks(checks)


class YamlRuleRepository:
    """A ``RuleRepository`` backed by a local YAML file of DQX checks.

    The file uses the standard DQX checks format, so the same file can be
    loaded by DQX tooling directly. An optional ``description`` per rule is
    kept for documentation and removed before the rules reach DQX.
    """

    def __init__(self, path: str | Path, validator: ChecksValidator | None = None) -> None:
        self._path = Path(path)
        self._validator = validator or _dqx_validate

    def load(self) -> tuple[QualityRuleSpec, ...]:
        """Read, parse and validate the rules file."""
        if not self._path.is_file():
            raise RuleValidationError(f"Rules file not found: {self._path}")
        raw = yaml.safe_load(self._path.read_text(encoding="utf-8"))
        return self.parse(raw)

    def parse(self, raw: object) -> tuple[QualityRuleSpec, ...]:
        """Parse already loaded YAML content into validated rule specs."""
        if not isinstance(raw, list) or not raw:
            raise RuleValidationError("Rules file must contain a non-empty list of rules")
        specs = tuple(self._to_spec(index, item) for index, item in enumerate(raw))
        names = [spec.name for spec in specs]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise RuleValidationError(f"Duplicate rule names: {', '.join(duplicates)}")
        self._validate_with_dqx(specs)
        return specs

    @staticmethod
    def _to_spec(index: int, item: object) -> QualityRuleSpec:
        if not isinstance(item, Mapping):
            raise RuleValidationError(f"Rule #{index + 1} must be a mapping")
        check = item.get("check")
        if not isinstance(check, Mapping) or not isinstance(check.get("function"), str):
            raise RuleValidationError(f"Rule #{index + 1} needs check.function")
        name = item.get("name") or f"{check['function']}_{index + 1}"
        criticality_raw = str(item.get("criticality", Criticality.ERROR.value)).lower()
        try:
            criticality = Criticality(criticality_raw)
        except ValueError as exc:
            raise RuleValidationError(
                f"Rule '{name}' has invalid criticality '{criticality_raw}'; use 'error' or 'warn'"
            ) from exc
        arguments = check.get("arguments") or {}
        if not isinstance(arguments, Mapping):
            raise RuleValidationError(f"Rule '{name}' check.arguments must be a mapping")
        return QualityRuleSpec(
            name=str(name),
            criticality=criticality,
            function=str(check["function"]),
            arguments=dict(arguments),
            description=str(item.get("description", "")),
        )

    def _validate_with_dqx(self, specs: Sequence[QualityRuleSpec]) -> None:
        status = self._validator([spec.to_dqx_metadata() for spec in specs])
        if getattr(status, "has_errors", False):
            raise RuleValidationError(f"DQX rejected the rules: {status}")


def to_dqx_checks(rules: Sequence[QualityRuleSpec]) -> list[dict[str, Any]]:
    """Convert rule specs to the metadata list DQX applies."""
    return [rule.to_dqx_metadata() for rule in rules]

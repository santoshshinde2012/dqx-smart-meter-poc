"""Tests for loading and validating declarative DQX rules."""

from __future__ import annotations

from pathlib import Path

import pytest

from dqx_smart_meter.domain.models import Criticality
from dqx_smart_meter.rules.loader import RuleValidationError, YamlRuleRepository, to_dqx_checks


def test_loads_project_rules(rules_path: Path) -> None:
    rules = YamlRuleRepository(rules_path).load()
    names = {rule.name for rule in rules}
    assert "meter_id_is_present" in names
    assert "reading_is_not_duplicate" in names
    assert any(rule.criticality is Criticality.ERROR for rule in rules)
    assert any(rule.criticality is Criticality.WARN for rule in rules)


def test_metadata_matches_dqx_format(rules_path: Path) -> None:
    checks = to_dqx_checks(YamlRuleRepository(rules_path).load())
    first = checks[0]
    assert set(first) == {"name", "criticality", "check"}
    assert "function" in first["check"]
    assert "description" not in first


def test_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(RuleValidationError, match="not found"):
        YamlRuleRepository(tmp_path / "missing.yml").load()


def test_invalid_criticality_raises(tmp_path: Path) -> None:
    path = tmp_path / "rules.yml"
    path.write_text(
        "- name: bad\n  criticality: fatal\n  check:\n    function: is_not_null\n"
        "    arguments:\n      column: meter_id\n"
    )
    with pytest.raises(RuleValidationError, match="criticality"):
        YamlRuleRepository(path).load()


def test_duplicate_names_raise(tmp_path: Path) -> None:
    rule = "- name: same\n  check:\n    function: is_not_null\n    arguments:\n      column: meter_id\n"
    path = tmp_path / "rules.yml"
    path.write_text(rule + rule)
    with pytest.raises(RuleValidationError, match="Duplicate"):
        YamlRuleRepository(path).load()


def test_unknown_function_rejected_by_dqx(tmp_path: Path) -> None:
    path = tmp_path / "rules.yml"
    path.write_text(
        "- name: nope\n  check:\n    function: does_not_exist\n    arguments:\n      column: meter_id\n"
    )
    with pytest.raises(Exception, match="does_not_exist|not found|Unknown|Invalid"):
        YamlRuleRepository(path).load()


def test_empty_file_raises(tmp_path: Path) -> None:
    path = tmp_path / "rules.yml"
    path.write_text("[]\n")
    with pytest.raises(RuleValidationError, match="non-empty"):
        YamlRuleRepository(path).load()

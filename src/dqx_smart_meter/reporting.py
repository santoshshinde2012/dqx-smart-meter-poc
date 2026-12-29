"""Plain-text report of a pipeline run."""

from __future__ import annotations

from dqx_smart_meter.pipeline import PipelineOutcome


def format_report(outcome: PipelineOutcome) -> str:
    """Format the run outcome as a readable text report."""
    s = outcome.summary
    lines = [
        "Smart meter quality gate result",
        "=" * 40,
        f"Input rows:        {s.input_rows}",
        f"Valid (silver):    {s.valid_rows}",
        f"Quarantined:       {s.quarantined_rows}",
        f"Rows with warning: {s.warning_rows}",
        f"                   {s.silver_warning_rows} Silver / {s.quarantined_warning_rows} quarantine",
        f"Pass rate:         {s.pass_rate:.2%}",
        f"Quarantine rate:   {s.quarantine_rate:.2%}",
        "",
        "Failures by rule",
        "-" * 40,
    ]
    lines += [f"{r.failed_rows:>6}  {r.criticality.value:<5}  {r.rule_name}" for r in s.rule_failures]
    lines += ["", "Quality by zone", "-" * 40]
    lines += [
        f"{z.zone:<10} input={z.input_rows:<5} valid={z.valid_rows:<5} "
        f"quarantined={z.quarantined_rows:<4} warnings={z.warning_rows:<4} pass_rate={z.pass_rate:.2%}"
        for z in s.zone_metrics
    ]
    lines += ["", "Outputs", "-" * 40]
    lines += [f"{name:<24} {location}" for name, location in outcome.outputs.items()]
    return "\n".join(lines)

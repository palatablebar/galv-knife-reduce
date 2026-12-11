"""Persist the adjudication verdict as machine JSON and human-readable Markdown."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .dto import SwitchVerdict

DEFAULT_JSON_PATH = os.path.join("reports", "grade_switch_verdict.json")
DEFAULT_MARKDOWN_PATH = os.path.join("docs", "SWITCH_ADJUDICATION_CONCLUSION.md")


def render_verdict_json(verdict: SwitchVerdict) -> str:
    return json.dumps(verdict.to_dict(), ensure_ascii=False, indent=2)


def write_verdict_artifacts(
    verdict: SwitchVerdict,
    json_path: str | os.PathLike[str] | None = DEFAULT_JSON_PATH,
    markdown_path: str | os.PathLike[str] | None = DEFAULT_MARKDOWN_PATH,
) -> dict[str, str]:
    """Write the verdict JSON and Markdown conclusion; ``None`` path skips that artifact."""
    written: dict[str, str] = {}
    if json_path is not None:
        json_file = Path(json_path)
        json_file.parent.mkdir(parents=True, exist_ok=True)
        json_file.write_text(render_verdict_json(verdict) + "\n", encoding="utf-8")
        written["json"] = str(json_file)
    if markdown_path is not None:
        md_file = Path(markdown_path)
        md_file.parent.mkdir(parents=True, exist_ok=True)
        md_file.write_text(verdict.to_markdown() + "\n", encoding="utf-8")
        written["markdown"] = str(md_file)
    return written


def verdict_summary_dict(verdict: SwitchVerdict) -> dict[str, Any]:
    """Compact one-screen summary used by CLI banners and HTTP responses."""
    return {
        "selected_mode": verdict.selected_mode,
        "all_constraints_passed": verdict.all_constraints_passed,
        "dual_quality_gate_passed": verdict.dual_quality_gate_passed,
        "time_budget_passed": verdict.time_budget_passed,
        "memory_gate_passed": verdict.memory_gate_passed,
        "modes": [
            {
                "mode": m.mode,
                "feasible": m.feasible,
                "coating_pass_rate": m.coating_pass_rate,
                "overblow_rate": m.overblow_rate,
                "switch_duration_ms": m.switch_duration_ms,
                "gate_failures": list(m.gate_failures),
            }
            for m in verdict.modes
        ],
        "conclusion": verdict.conclusion,
    }

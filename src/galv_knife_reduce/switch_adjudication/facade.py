"""Public facade for the grade-change switch adjudication / shadow trial subpackage."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .acceptance import SwitchAcceptanceReplay, max_batch_delta, run_switch_acceptance
from .conclusion import (
    DEFAULT_JSON_PATH,
    DEFAULT_MARKDOWN_PATH,
    render_verdict_json,
    verdict_summary_dict,
    write_verdict_artifacts,
)
from .dto import (
    AcceptanceCheck,
    AdjudicationConfig,
    EVENT_SHADOW_TRIAL,
    EVENT_SWITCH_ADJUDICATION,
    EVENT_SWITCH_PROMOTION,
    ModeEvaluation,
    ShadowTrialReport,
    SwitchAcceptanceReport,
    SwitchMode,
    SwitchProcedureSpec,
    SwitchVerdict,
)
from .shadow import ShadowTrialRunner
from .simulator import (
    GradeSwitchAdjudicator,
    GradeSwitchSimulator,
    default_candidate_policy,
    default_old_policy,
    default_procedure_specs,
)

if TYPE_CHECKING:
    from ..galv_policy_store.dto import GalvPolicyVersion


def adjudicate_grade_switch(
    config: AdjudicationConfig | None = None,
    old_policy: GalvPolicyVersion | None = None,
    candidate_policy: GalvPolicyVersion | None = None,
) -> SwitchVerdict:
    """Run the default three-procedure grade-switch adjudication and return the verdict."""
    return GradeSwitchAdjudicator(config=config).evaluate(old_policy, candidate_policy)


# Descriptive alias for callers using the shorter "switch" vocabulary.
adjudicate_switch = adjudicate_grade_switch

__all__ = [
    "AcceptanceCheck",
    "AdjudicationConfig",
    "DEFAULT_JSON_PATH",
    "DEFAULT_MARKDOWN_PATH",
    "EVENT_SHADOW_TRIAL",
    "EVENT_SWITCH_ADJUDICATION",
    "EVENT_SWITCH_PROMOTION",
    "GradeSwitchAdjudicator",
    "GradeSwitchSimulator",
    "ModeEvaluation",
    "ShadowTrialReport",
    "ShadowTrialRunner",
    "SwitchAcceptanceReplay",
    "SwitchAcceptanceReport",
    "SwitchMode",
    "SwitchProcedureSpec",
    "SwitchVerdict",
    "adjudicate_grade_switch",
    "adjudicate_switch",
    "default_candidate_policy",
    "default_old_policy",
    "default_procedure_specs",
    "max_batch_delta",
    "render_verdict_json",
    "run_switch_acceptance",
    "verdict_summary_dict",
    "write_verdict_artifacts",
]

"""Galvanizing air-knife zinc coating shard reduction and dross isolation package."""

from .coordinator import GalvanizingCoordinator
from .http_api import GalvHTTPApplication, create_http_server
from .switch_adjudication import (
    AdjudicationConfig,
    GradeSwitchAdjudicator,
    ShadowTrialRunner,
    SwitchAcceptanceReplay,
    SwitchMode,
    SwitchVerdict,
    adjudicate_grade_switch,
    write_verdict_artifacts,
)

__all__ = [
    "GalvHTTPApplication",
    "GalvanizingCoordinator",
    "create_http_server",
    "GradeSwitchAdjudicator",
    "AdjudicationConfig",
    "SwitchVerdict",
    "SwitchMode",
    "ShadowTrialRunner",
    "SwitchAcceptanceReplay",
    "adjudicate_grade_switch",
    "write_verdict_artifacts",
]

__version__ = "0.1.0"

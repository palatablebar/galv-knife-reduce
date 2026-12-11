"""DTOs for grade-change switch adjudication, shadow trial, and acceptance replay."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class SwitchMode(str, Enum):
    """Candidate grade-change execution procedures compared by the adjudicator."""

    FAST_CUT = "fast_cut"
    LONG_WINDOW = "long_window"
    ADAPTIVE_GATED = "adaptive_gated"

    @classmethod
    def from_any(cls, value: str | SwitchMode | None) -> SwitchMode | None:
        if value is None:
            return None
        if isinstance(value, cls):
            return value
        token = str(value).strip().lower().replace("-", "_")
        aliases = {
            "fast": cls.FAST_CUT,
            "fast_switch": cls.FAST_CUT,
            "quick_cut": cls.FAST_CUT,
            "quick": cls.FAST_CUT,
            "direct_cut": cls.FAST_CUT,
            "快切": cls.FAST_CUT,
            "long": cls.LONG_WINDOW,
            "long_trial": cls.LONG_WINDOW,
            "long_window_trial": cls.LONG_WINDOW,
            "windowed": cls.LONG_WINDOW,
            "长窗": cls.LONG_WINDOW,
            "长窗试行": cls.LONG_WINDOW,
            "adaptive": cls.ADAPTIVE_GATED,
            "gated": cls.ADAPTIVE_GATED,
            "adaptive_gate": cls.ADAPTIVE_GATED,
            "gated_adaptive": cls.ADAPTIVE_GATED,
            "guard": cls.ADAPTIVE_GATED,
            "自适应守卫": cls.ADAPTIVE_GATED,
        }
        if token in aliases:
            return aliases[token]
        for member in cls:
            if token == member.value:
                return member
        return None


# Stable event names shared with the WAL audit stream.
EVENT_SHADOW_TRIAL = "SHADOW_TRIAL"
EVENT_SWITCH_ADJUDICATION = "STRATEGY_ADJUDICATION"
EVENT_SWITCH_PROMOTION = "SWITCH_PROMOTION"


@dataclass(frozen=True)
class SwitchProcedureSpec:
    """Parameterised grade-change procedure under comparison."""

    mode: str
    label_zh: str
    trial_window_cycles: int
    ramp_cycles: int
    guard: bool
    edge_boost_kpa: float
    catchup_overshoot_kpa: float
    catch_tau_cycles: float
    catch_window_cycles: int
    trim_lr: float
    trim_err_clip: float
    calibration_full_cycles: float = 6.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "label_zh": self.label_zh,
            "trial_window_cycles": self.trial_window_cycles,
            "ramp_cycles": self.ramp_cycles,
            "guard": self.guard,
            "edge_boost_kpa": self.edge_boost_kpa,
            "catchup_overshoot_kpa": self.catchup_overshoot_kpa,
            "catch_tau_cycles": self.catch_tau_cycles,
            "catch_window_cycles": self.catch_window_cycles,
            "trim_lr": self.trim_lr,
            "trim_err_clip": self.trim_err_clip,
            "calibration_full_cycles": self.calibration_full_cycles,
        }


@dataclass(frozen=True)
class AdjudicationConfig:
    """Thresholds and resource budgets for the simultaneous dual-quality gate."""

    zones: int = 6
    horizon_cycles: int = 24
    boundary_cycle: int = 6
    coil_period_ms: int = 60_000
    coating_tolerance_gsm: float = 2.0
    coating_pass_rate_min: float = 0.95
    coating_mean_abs_dev_max_gsm: float = 1.5
    overblow_rate_max: float = 0.02
    overblow_pressure_limit_kpa: float = 40.0
    gap_floor_mm: float = 1.02
    baseline_switch_cycles: int = 6
    peak_memory_limit_kib: float = 256.0
    memory_growth_ratio_max: float = 3.0
    evidence_cycles: int = 3

    @property
    def baseline_switch_ms(self) -> float:
        return float(self.baseline_switch_cycles * self.coil_period_ms)

    def to_dict(self) -> dict[str, Any]:
        return {
            "zones": self.zones,
            "horizon_cycles": self.horizon_cycles,
            "boundary_cycle": self.boundary_cycle,
            "coil_period_ms": self.coil_period_ms,
            "coating_tolerance_gsm": self.coating_tolerance_gsm,
            "coating_pass_rate_min": self.coating_pass_rate_min,
            "coating_mean_abs_dev_max_gsm": self.coating_mean_abs_dev_max_gsm,
            "overblow_rate_max": self.overblow_rate_max,
            "overblow_pressure_limit_kpa": self.overblow_pressure_limit_kpa,
            "gap_floor_mm": self.gap_floor_mm,
            "baseline_switch_cycles": self.baseline_switch_cycles,
            "baseline_switch_ms": self.baseline_switch_ms,
            "peak_memory_limit_kib": self.peak_memory_limit_kib,
            "memory_growth_ratio_max": self.memory_growth_ratio_max,
        }


@dataclass(frozen=True)
class ModeEvaluation:
    """Measured quality, timing, and memory evidence for one switch procedure."""

    mode: str
    label_zh: str
    trial_window_cycles: int
    ramp_cycles: int
    switch_operation_cycles: int
    switch_duration_ms: float
    evaluated_zone_cycles: int
    coating_pass_rate: float
    coating_mean_abs_deviation_gsm: float
    coating_max_abs_deviation_gsm: float
    coating_compliant: bool
    overblow_rate: float
    overblow_event_count: int
    overblow_compliant: bool
    time_within_baseline: bool
    memory_peak_kib: float
    memory_within_limit: bool
    feasible: bool
    score: float
    evidence: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    gate_failures: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "label_zh": self.label_zh,
            "trial_window_cycles": self.trial_window_cycles,
            "ramp_cycles": self.ramp_cycles,
            "switch_operation_cycles": self.switch_operation_cycles,
            "switch_duration_ms": round(self.switch_duration_ms, 3),
            "switch_duration_s": round(self.switch_duration_ms / 1000.0, 3),
            "evaluated_zone_cycles": self.evaluated_zone_cycles,
            "coating_pass_rate": round(self.coating_pass_rate, 6),
            "coating_mean_abs_deviation_gsm": round(self.coating_mean_abs_deviation_gsm, 4),
            "coating_max_abs_deviation_gsm": round(self.coating_max_abs_deviation_gsm, 4),
            "coating_compliant": self.coating_compliant,
            "overblow_rate": round(self.overblow_rate, 6),
            "overblow_event_count": self.overblow_event_count,
            "overblow_compliant": self.overblow_compliant,
            "time_within_baseline": self.time_within_baseline,
            "peak_memory_kib": round(self.memory_peak_kib, 3),
            "memory_peak_kib": round(self.memory_peak_kib, 3),
            "memory_within_limit": self.memory_within_limit,
            "feasible": self.feasible,
            "score": round(self.score, 6),
            "gate_failures": list(self.gate_failures),
            "evidence": list(self.evidence),
        }


@dataclass(frozen=True)
class SwitchVerdict:
    """Adjudication result: compared procedures, selected one, and written conclusion."""

    generated_ts_ms: int
    old_policy_version: int
    candidate_policy_version: int
    config: AdjudicationConfig
    modes: tuple[ModeEvaluation, ...]
    selected_mode: str | None
    selection_reason: str
    dual_quality_gate_passed: bool
    time_budget_passed: bool
    memory_gate_passed: bool
    all_constraints_passed: bool
    conclusion: str
    conclusion_lines: tuple[str, ...]
    memory_probe: dict[str, float] = field(default_factory=dict)
    audit_row_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_ts_ms": self.generated_ts_ms,
            "old_policy_version": self.old_policy_version,
            "candidate_policy_version": self.candidate_policy_version,
            "config": self.config.to_dict(),
            "modes": [m.to_dict() for m in self.modes],
            "selected_mode": self.selected_mode,
            "selected_mode_zh": next((m.label_zh for m in self.modes if m.mode == self.selected_mode), None),
            "selection_reason": self.selection_reason,
            "dual_quality_gate_passed": self.dual_quality_gate_passed,
            "time_budget_passed": self.time_budget_passed,
            "memory_gate_passed": self.memory_gate_passed,
            "all_constraints_passed": self.all_constraints_passed,
            "passed": self.all_constraints_passed,
            "conclusion": self.conclusion,
            "conclusion_lines": list(self.conclusion_lines),
            "memory_probe": {k: round(v, 3) for k, v in self.memory_probe.items()},
            "audit_row_id": self.audit_row_id,
        }

    def to_markdown(self) -> str:
        lines = [
            "# 换牌策略裁决结论（气刀薄边严控）",
            "",
            f"- 生成时间戳(ms): `{self.generated_ts_ms}`",
            f"- 现网生效策略版本: v{self.old_policy_version}；候选薄边严控策略: v{self.candidate_policy_version}",
            f"- 裁决结果: **{self.selected_mode or '无可行方案'}**"
            + (f"（{next((m.label_zh for m in self.modes if m.mode == self.selected_mode), '')}）" if self.selected_mode else ""),
            f"- 双质量门（附着量 + 过吹率）: {'通过' if self.dual_quality_gate_passed else '未通过'}；"
            f"换牌耗时预算: {'守住' if self.time_budget_passed else '超限'}；"
            f"气刀峰值内存: {'守住现网上限' if self.memory_gate_passed else '超限'}",
            "",
            "## 方案对拍证据",
            "",
            "| 方案 | 换牌占用 | 附着量合格率 | 平均绝对偏差(g/m²) | 过吹率 | 过吹次数 | 耗时门 | 内存门 | 裁决 |",
            "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
        ]
        for m in self.modes:
            lines.append(
                f"| {m.label_zh}(`{m.mode}`) | {m.switch_duration_ms / 1000:.0f}s "
                f"(≤{self.config.baseline_switch_ms / 1000:.0f}s) | {m.coating_pass_rate:.3f} "
                f"(≥{self.config.coating_pass_rate_min:.2f}) | {m.coating_mean_abs_deviation_gsm:.2f} | "
                f"{m.overblow_rate:.3%} (≤{self.config.overblow_rate_max:.1%}) | {m.overblow_event_count} | "
                f"{'✓' if m.time_within_baseline else '✗'} | {'✓' if m.memory_within_limit else '✗'} | "
                f"{'**入选**' if m.mode == self.selected_mode else '拒收'} |"
            )
        lines.extend(["", "## 裁决与结论", ""])
        lines.extend(self.conclusion_lines)
        lines.append("")
        lines.append("> 本结论由 `galv_knife_reduce.switch_adjudication` 确定性裁决生成，"
                     "数值模型为可复现的换牌过渡数字孪生；影子试行全程不修改现网风压指令与汇总状态。")
        return "\n".join(lines)


@dataclass(frozen=True)
class ShadowTrialReport:
    """Isolated dual-version shadow evaluation that never touches live accumulators."""

    candidate_policy_version: int
    baseline_policy_version: int | None
    frame_count: int
    active_count: int
    shadow_shard_id: str
    shadow_digest: str
    total_active_count: int
    zone_snapshots: dict[str, dict[str, Any]]
    param_state: dict[str, Any]
    quarantined_coils: tuple[str, ...]
    micro_batches: int
    comparison: dict[str, Any]
    isolated: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_policy_version": self.candidate_policy_version,
            "baseline_policy_version": self.baseline_policy_version,
            "frame_count": self.frame_count,
            "active_count": self.active_count,
            "shadow_shard_id": self.shadow_shard_id,
            "shadow_digest": self.shadow_digest,
            "total_active_count": self.total_active_count,
            "zone_snapshots": self.zone_snapshots,
            "param_state": self.param_state,
            "quarantined_coils": list(self.quarantined_coils),
            "micro_batches": self.micro_batches,
            "comparison": self.comparison,
            "isolated": self.isolated,
        }


@dataclass(frozen=True)
class AcceptanceCheck:
    """One narrative acceptance clause verified by the end-to-end replay."""

    name: str
    passed: bool
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "detail": self.detail}


@dataclass(frozen=True)
class SwitchAcceptanceReport:
    """Full incident-to-verdict acceptance replay with every clause checked."""

    passed: bool
    verdict: SwitchVerdict
    shadow_trial: dict[str, Any] | None
    checks: tuple[AcceptanceCheck, ...]
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": "switch-adjudication",
            "passed": self.passed,
            "verdict": self.verdict.to_dict(),
            "shadow_trial": self.shadow_trial,
            "checks": [c.to_dict() for c in self.checks],
            "evidence": self.evidence,
        }

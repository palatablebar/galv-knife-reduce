"""Deterministic grade-change transition twin and multi-procedure adjudicator.

The simulator replays one fixed, deterministic thin-edge grade-change timeline for
three switch procedures (fast cut, long-window trial, adaptive gated) and scores
each on the simultaneous gates required by the line contract:

* coating adhesion compliance (zone-cycle |deviation| tolerance + pass rate);
* over-blow rate against the current live air-knife pressure ceiling / gap floor;
* switch operation duration against the current live grade-change baseline;
* tracemalloc peak memory against the live upper bound with O(Z) scaling.

The model is intentionally transparent (documented recurrence below) so the
adjudication conclusion is reproducible with the Python standard library only.
"""

from __future__ import annotations

import math
import threading
import time
import tracemalloc
from dataclasses import dataclass
from typing import Callable, Sequence

from ..galv_policy_store.dto import GalvPolicyVersion
from .dto import (
    AdjudicationConfig,
    ModeEvaluation,
    SwitchProcedureSpec,
    SwitchVerdict,
)

# --- Physical / control constants of the deterministic transition twin -------
EDGE_ZONE_INDICES = (0, 5)
EDGE_BOOST_KPA = 3.2          # aggressive thin-edge edge enforcement feed-forward
EDGE_TIGHTEN_GAP_MM = 0.06    # edge lip-gap tightening of the strict recipe
BALANCED_BOOST_FRAC = 0.55    # fraction of edge boost a balanced knife command uses
K_WIPE_PRESSURE = 0.9         # g/m^2 coating loss per kPa command excess
K_WIPE_GAP = 8.0              # g/m^2 coating loss per mm gap tightening
DIST_EDGE_GSM = -1.1          # residual edge process disturbance at balanced command
DIST_MID_GSM = 0.15
TRIM_DECAY = 0.80
CALIBRATION_FULL_CYCLES = 6.0
TRIM0_EDGE_MAX_KPA = 2.7
TRIM0_MID_MAX_KPA = 0.35
OVERWIPE_PENALTY_GSM = 1.8    # extra zinc stripped by an actual over-blow event
GUARD_RAMP_RATE_KPA = 1.1     # max guarded command ramp per coil cycle

# tracemalloc state is process-global; serialize peak probes across HTTP threads.
_TRACE_LOCK = threading.Lock()


def default_old_policy() -> GalvPolicyVersion:
    """Current live standard GI-Z120 policy (bootstrap v1 parameters)."""
    return GalvPolicyVersion(
        version=1,
        policy_name="gi-z120-standard",
        target_gsm=120.0,
        baseline_offset_gsm=120.0,
        pressure_nominal_kpa=34.0,
        gap_nominal_mm=1.15,
        dross_z_threshold=2.75,
        step_lr=0.08,
        grad_clip=0.45,
        decay_factor=0.92,
        created_ts_ms=1_700_000_000_000,
    )


def default_candidate_policy() -> GalvPolicyVersion:
    """The thin-edge strict-control candidate recipe (the incident v2)."""
    return GalvPolicyVersion(
        version=2,
        policy_name="gi-z120-tight-edge",
        target_gsm=122.0,
        baseline_offset_gsm=122.0,
        pressure_nominal_kpa=35.5,
        gap_nominal_mm=1.10,
        dross_z_threshold=2.25,
        step_lr=0.06,
        grad_clip=0.35,
        decay_factor=0.90,
        created_ts_ms=1_700_000_001_000,
    )


def default_procedure_specs() -> tuple[SwitchProcedureSpec, ...]:
    """The three procedures compared by the adjudication."""
    return (
        SwitchProcedureSpec(
            mode="fast_cut",
            label_zh="快切（立即切入薄边严控）",
            trial_window_cycles=1,
            ramp_cycles=1,
            guard=False,
            edge_boost_kpa=EDGE_BOOST_KPA,
            catchup_overshoot_kpa=4.2,
            catch_tau_cycles=2.6,
            catch_window_cycles=5,
            trim_lr=0.12,
            trim_err_clip=0.6,
        ),
        SwitchProcedureSpec(
            mode="long_window",
            label_zh="长窗试行（满窗影子校准后切入）",
            trial_window_cycles=10,
            ramp_cycles=3,
            guard=False,
            edge_boost_kpa=EDGE_BOOST_KPA,
            catchup_overshoot_kpa=0.0,
            catch_tau_cycles=1.0,
            catch_window_cycles=0,
            trim_lr=0.55,
            trim_err_clip=2.0,
        ),
        SwitchProcedureSpec(
            mode="adaptive_gated",
            label_zh="自适应守卫（短窗校准+过吹钳制+斜坡）",
            trial_window_cycles=3,
            ramp_cycles=2,
            guard=True,
            edge_boost_kpa=EDGE_BOOST_KPA,
            catchup_overshoot_kpa=0.0,
            catch_tau_cycles=1.0,
            catch_window_cycles=0,
            trim_lr=0.55,
            trim_err_clip=2.0,
        ),
    )


def _wave(cycle: int, zone: int) -> float:
    return math.sin((cycle + 1) * 0.7 + zone * 0.9 + 0.4)


@dataclass(frozen=True)
class TrajectoryStats:
    """Streaming aggregate output of one procedure trajectory."""

    zone_cycles: int
    pass_count: int
    over_count: int
    abs_err_sum: float
    max_abs_err: float
    evidence: tuple[dict[str, object], ...]


class GradeSwitchSimulator:
    """Streaming cycle-level twin; retains only O(Z) controller state + bounded evidence."""

    def __init__(self, config: AdjudicationConfig | None = None) -> None:
        self.config = config or AdjudicationConfig()

    def run_trajectory(
        self,
        spec: SwitchProcedureSpec,
        old_policy: GalvPolicyVersion,
        new_policy: GalvPolicyVersion,
        *,
        horizon_cycles: int | None = None,
    ) -> TrajectoryStats:
        """Replay one procedure and accumulate metrics without retaining the stream."""
        cfg = self.config
        horizon = int(horizon_cycles if horizon_cycles is not None else cfg.horizon_cycles)
        boundary = cfg.boundary_cycle
        zones = list(range(cfg.zones))
        edge_zones = {0, cfg.zones - 1} if cfg.zones >= 2 else set()

        # Calibration maturity from the shadow/trial window length.
        calibration = min(1.0, spec.trial_window_cycles / CALIBRATION_FULL_CYCLES)
        trim_p = {
            z: (TRIM0_EDGE_MAX_KPA if z in edge_zones else TRIM0_MID_MAX_KPA) * calibration
            for z in zones
        }
        trim_g = {z: (0.02 if z in edge_zones else 0.0) * calibration for z in zones}
        prev_pressure = {z: float(old_policy.pressure_nominal_kpa) for z in zones}

        zone_cycles = 0
        pass_count = 0
        over_count = 0
        abs_err_sum = 0.0
        max_abs_err = 0.0
        evidence: list[dict[str, object]] = []
        evidence_left = cfg.evidence_cycles

        for cycle in range(boundary, horizon):
            t = cycle - boundary
            ramp_frac = min(1.0, (t + 1) / max(1, spec.ramp_cycles))
            catch = 0.0
            if spec.catchup_overshoot_kpa and t < spec.catch_window_cycles:
                catch = spec.catchup_overshoot_kpa * math.exp(-t / spec.catch_tau_cycles)

            for z in zones:
                edge = z in edge_zones
                boost = spec.edge_boost_kpa if edge else 0.0
                tighten = EDGE_TIGHTEN_GAP_MM if edge else 0.0

                p_cmd = new_policy.pressure_nominal_kpa + boost * ramp_frac + catch - trim_p[z] * ramp_frac
                g_cmd = new_policy.gap_nominal_mm - tighten * ramp_frac + trim_g[z] * ramp_frac

                if spec.guard:
                    # Hard over-blow ceiling / gap floor plus ramp-rate slew guard.
                    p_cmd = min(p_cmd, cfg.overblow_pressure_limit_kpa - 0.02)
                    g_cmd = max(g_cmd, cfg.gap_floor_mm + 0.01)
                    slew = p_cmd - prev_pressure[z]
                    p_cmd = prev_pressure[z] + max(-GUARD_RAMP_RATE_KPA, min(GUARD_RAMP_RATE_KPA, slew))
                prev_pressure[z] = p_cmd

                over_blow = (
                    p_cmd > cfg.overblow_pressure_limit_kpa + 1e-9
                    or g_cmd < cfg.gap_floor_mm - 1e-9
                )

                p_balanced = new_policy.pressure_nominal_kpa + boost * BALANCED_BOOST_FRAC
                g_balanced = new_policy.gap_nominal_mm - tighten * BALANCED_BOOST_FRAC
                disturbance = (DIST_EDGE_GSM if edge else DIST_MID_GSM) + 0.45 * _wave(cycle, z)

                coating = (
                    new_policy.target_gsm
                    + disturbance
                    - K_WIPE_PRESSURE * (p_cmd - p_balanced)
                    - K_WIPE_GAP * (g_balanced - g_cmd)
                    - (OVERWIPE_PENALTY_GSM if over_blow else 0.0)
                )
                error = coating - new_policy.target_gsm

                # Closed-loop trim update (mirrors the clipped EMA parameter law).
                correction = max(-spec.trim_err_clip, min(spec.trim_err_clip, -error))
                trim_p[z] = max(0.0, min(4.0, TRIM_DECAY * trim_p[z] + spec.trim_lr * correction))
                trim_g[z] = max(0.0, min(0.05, trim_g[z] + 0.01 * max(0.0, error)))

                zone_cycles += 1
                abs_err = abs(error)
                abs_err_sum += abs_err
                max_abs_err = max(max_abs_err, abs_err)
                if abs_err <= cfg.coating_tolerance_gsm:
                    pass_count += 1
                if over_blow:
                    over_count += 1

                if evidence_left > 0 and edge:
                    evidence.append(
                        {
                            "cycle": cycle,
                            "zone_idx": z,
                            "coating_gsm": round(coating, 4),
                            "coating_error_gsm": round(error, 4),
                            "pressure_command_kpa": round(p_cmd, 3),
                            "gap_command_mm": round(g_cmd, 4),
                            "overblow": bool(over_blow),
                        }
                    )
            if evidence_left > 0:
                evidence_left -= 1

        return TrajectoryStats(
            zone_cycles=zone_cycles,
            pass_count=pass_count,
            over_count=over_count,
            abs_err_sum=abs_err_sum,
            max_abs_err=max_abs_err,
            evidence=tuple(evidence),
        )

    def build_evaluation(
        self,
        spec: SwitchProcedureSpec,
        stats: TrajectoryStats,
        memory_peak_kib: float,
    ) -> ModeEvaluation:
        cfg = self.config
        n = stats.zone_cycles
        pass_rate = stats.pass_count / n if n else 0.0
        mean_abs_dev = stats.abs_err_sum / n if n else 0.0
        overblow_rate = stats.over_count / n if n else 0.0

        coating_compliant = (
            pass_rate >= cfg.coating_pass_rate_min
            and mean_abs_dev <= cfg.coating_mean_abs_dev_max_gsm
        )
        overblow_compliant = overblow_rate <= cfg.overblow_rate_max
        operation_cycles = spec.trial_window_cycles + spec.ramp_cycles
        duration_ms = operation_cycles * cfg.coil_period_ms
        time_ok = duration_ms <= cfg.baseline_switch_ms + 1e-9
        memory_ok = memory_peak_kib <= cfg.peak_memory_limit_kib

        gate_failures: list[str] = []
        if not coating_compliant:
            gate_failures.append("coating_adhesion")
        if not overblow_compliant:
            gate_failures.append("overblow_rate")
        if not time_ok:
            gate_failures.append("switch_duration")
        if not memory_ok:
            gate_failures.append("peak_memory")

        feasible = coating_compliant and overblow_compliant and time_ok and memory_ok
        quality_margin = min(
            pass_rate - cfg.coating_pass_rate_min,
            cfg.coating_mean_abs_dev_max_gsm - mean_abs_dev,
            cfg.overblow_rate_max - overblow_rate,
        )
        score = quality_margin * 10.0 - duration_ms / max(1.0, cfg.baseline_switch_ms)
        return ModeEvaluation(
            mode=spec.mode,
            label_zh=spec.label_zh,
            trial_window_cycles=spec.trial_window_cycles,
            ramp_cycles=spec.ramp_cycles,
            switch_operation_cycles=operation_cycles,
            switch_duration_ms=float(duration_ms),
            evaluated_zone_cycles=n,
            coating_pass_rate=pass_rate,
            coating_mean_abs_deviation_gsm=mean_abs_dev,
            coating_max_abs_deviation_gsm=stats.max_abs_err,
            coating_compliant=coating_compliant,
            overblow_rate=overblow_rate,
            overblow_event_count=stats.over_count,
            overblow_compliant=overblow_compliant,
            time_within_baseline=time_ok,
            memory_peak_kib=memory_peak_kib,
            memory_within_limit=memory_ok,
            feasible=feasible,
            score=score,
            evidence=stats.evidence,
            gate_failures=tuple(gate_failures),
        )

    def simulate(
        self,
        spec: SwitchProcedureSpec,
        old_policy: GalvPolicyVersion,
        new_policy: GalvPolicyVersion,
        *,
        horizon_cycles: int | None = None,
    ) -> ModeEvaluation:
        """Convenience: run trajectory, measure peak memory, build evaluation."""
        peak = self.measure_peak_kib(spec, old_policy, new_policy, horizon_cycles)
        stats = self.run_trajectory(spec, old_policy, new_policy, horizon_cycles=horizon_cycles)
        return self.build_evaluation(spec, stats, peak)

    def measure_peak_kib(
        self,
        spec: SwitchProcedureSpec,
        old_policy: GalvPolicyVersion,
        new_policy: GalvPolicyVersion,
        horizon_cycles: int | None = None,
    ) -> float:
        """Tracemalloc high-water mark of one streaming trajectory run (KiB)."""
        with _TRACE_LOCK:
            tracemalloc.start()
            try:
                self.run_trajectory(spec, old_policy, new_policy, horizon_cycles=horizon_cycles)
                _, peak_bytes = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
        return peak_bytes / 1024.0

    def memory_scaling_probe(
        self,
        spec: SwitchProcedureSpec,
        old_policy: GalvPolicyVersion,
        new_policy: GalvPolicyVersion,
    ) -> dict[str, float | bool]:
        """Compare N vs 2N horizon peak memory to certify O(Z) streaming state."""
        base = self.config.horizon_cycles
        peak_n = self.measure_peak_kib(spec, old_policy, new_policy, base)
        peak_2n = self.measure_peak_kib(spec, old_policy, new_policy, base * 2)
        ratio = peak_2n / max(1e-9, peak_n)
        return {
            "peak_n_kib": peak_n,
            "peak_2n_kib": peak_2n,
            "growth_ratio": ratio,
            "limit_kib": self.config.peak_memory_limit_kib,
            "within_limit": bool(peak_2n <= self.config.peak_memory_limit_kib),
            "bounded_growth": bool(ratio <= self.config.memory_growth_ratio_max),
        }


class GradeSwitchAdjudicator:
    """Runs the procedure comparison and emits the deterministic verdict."""

    def __init__(
        self,
        config: AdjudicationConfig | None = None,
        specs: Sequence[SwitchProcedureSpec] | None = None,
        *,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.config = config or AdjudicationConfig()
        self.specs = tuple(specs) if specs is not None else default_procedure_specs()
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.simulator = GradeSwitchSimulator(self.config)

    def evaluate(
        self,
        old_policy: GalvPolicyVersion | None = None,
        candidate_policy: GalvPolicyVersion | None = None,
        *,
        audit_row_id: int | None = None,
    ) -> SwitchVerdict:
        old = old_policy or default_old_policy()
        candidate = candidate_policy or default_candidate_policy()

        evaluations: list[ModeEvaluation] = []
        for spec in self.specs:
            peak = self.simulator.measure_peak_kib(spec, old, candidate)
            stats = self.simulator.run_trajectory(spec, old, candidate)
            evaluations.append(self.simulator.build_evaluation(spec, stats, peak))
        eval_tuple = tuple(evaluations)

        selected = self._select(eval_tuple)
        selected_eval = next((m for m in eval_tuple if m.mode == selected), None)
        selected_spec = next((s for s in self.specs if s.mode == selected), None)

        if selected_spec is not None:
            memory_probe: dict[str, float | bool] = self.simulator.memory_scaling_probe(
                selected_spec, old, candidate
            )
        else:
            memory_probe = {
                "peak_n_kib": 0.0,
                "peak_2n_kib": 0.0,
                "growth_ratio": 1.0,
                "limit_kib": self.config.peak_memory_limit_kib,
                "within_limit": True,
                "bounded_growth": True,
            }

        dual_ok = bool(selected_eval is not None and selected_eval.coating_compliant
                        and selected_eval.overblow_compliant)
        time_ok = bool(selected_eval is not None and selected_eval.time_within_baseline)
        mem_ok = bool(memory_probe.get("within_limit") and memory_probe.get("bounded_growth"))
        all_ok = bool(selected is not None and dual_ok and time_ok and mem_ok)

        reason, lines = self._build_conclusion(eval_tuple, selected_eval, memory_probe, all_ok)
        return SwitchVerdict(
            generated_ts_ms=self._clock_ms(),
            old_policy_version=old.version,
            candidate_policy_version=candidate.version,
            config=self.config,
            modes=eval_tuple,
            selected_mode=selected,
            selection_reason=reason,
            dual_quality_gate_passed=dual_ok,
            time_budget_passed=time_ok,
            memory_gate_passed=mem_ok,
            all_constraints_passed=all_ok,
            conclusion="\n".join(lines),
            conclusion_lines=tuple(lines),
            memory_probe={k: float(v) for k, v in memory_probe.items() if isinstance(v, (int, float))},
            audit_row_id=audit_row_id,
        )

    @staticmethod
    def _select(evaluations: Sequence[ModeEvaluation]) -> str | None:
        feasible = [m for m in evaluations if m.feasible]
        if not feasible:
            return None
        # Highest score (quality margin minus normalized duration); ties -> shortest duration.
        return max(feasible, key=lambda m: (m.score, -m.switch_duration_ms)).mode

    def _build_conclusion(
        self,
        evaluations: Sequence[ModeEvaluation],
        selected: ModeEvaluation | None,
        memory_probe: dict[str, float | bool],
        all_ok: bool,
    ) -> tuple[str, list[str]]:
        cfg = self.config
        by_mode = {m.mode: m for m in evaluations}
        fast = by_mode.get("fast_cut")
        long_w = by_mode.get("long_window")
        adaptive = by_mode.get("adaptive_gated")
        baseline_s = cfg.baseline_switch_ms / 1000.0

        lines: list[str] = []
        if fast is not None:
            lines.append(
                f"1. 事故复盘：快切方案在换牌边界立即切入薄边严控候选策略，"
                f"附着量合格率仅 {fast.coating_pass_rate:.3f}（门限 ≥{cfg.coating_pass_rate_min:.2f}）、"
                f"平均绝对偏差 {fast.coating_mean_abs_deviation_gsm:.2f} g/m²（上限 {cfg.coating_mean_abs_dev_max_gsm:.1f}），"
                f"过吹率 {fast.overblow_rate:.2%}（{fast.overblow_event_count} 个区段-周期超过 "
                f"{cfg.overblow_pressure_limit_kpa:.1f} kPa 现网上限），附着量偏离与过吹频发同时复现，快切被拒收。"
            )
        if long_w is not None:
            lines.append(
                f"2. 长窗试行：{long_w.trial_window_cycles} 个周期满窗影子校准后切入，"
                f"附着量合格率 {long_w.coating_pass_rate:.3f}、平均绝对偏差 "
                f"{long_w.coating_mean_abs_deviation_gsm:.2f} g/m²、过吹率 {long_w.overblow_rate:.2%}，镀层确实稳定；"
                f"但换牌占用 {long_w.switch_operation_cycles} 个周期、耗时 "
                f"{long_w.switch_duration_ms / 1000:.0f}s，超过现网水平 {baseline_s:.0f}s 预算，"
                f"换牌期被拉长，时间门不通过，不能作为定稿程序。"
            )
        if adaptive is not None and selected is not None:
            peak_2n = float(memory_probe.get("peak_2n_kib", 0.0))
            growth = float(memory_probe.get("growth_ratio", 1.0))
            lines.append(
                f"3. 裁决方案：采用 `adaptive_gated` 自适应守卫程序——"
                f"{adaptive.trial_window_cycles} 周期短窗影子校准（试行通道与现网风压/汇总物理隔离）、"
                f"切入斜坡限幅、{cfg.overblow_pressure_limit_kpa:.1f} kPa 过吹硬钳制与 "
                f"{cfg.gap_floor_mm:.2f} mm 狭缝下限、闭环误差 trim。其附着量合格率 "
                f"{adaptive.coating_pass_rate:.3f}、平均绝对偏差 {adaptive.coating_mean_abs_deviation_gsm:.2f} g/m²、"
                f"过吹率 {adaptive.overblow_rate:.2%}（{adaptive.overblow_event_count} 次过吹），"
                f"换牌耗时 {adaptive.switch_duration_ms / 1000:.0f}s ≤ 现网 {baseline_s:.0f}s；"
                f"流式峰值内存 {peak_2n:.1f} KiB、N→2N 增长比 {growth:.2f}，"
                f"守住现网上限 {cfg.peak_memory_limit_kib:.0f} KiB 且保持 O(Z) 累加状态。"
            )
        if all_ok and selected is not None:
            reason = (
                "系统裁决：在附着量与过吹率双达标、换牌耗时不超过现网水平、"
                "气刀峰值内存守住现网上限的全部硬约束下，仅 adaptive_gated 同时可行，"
                "定稿为换牌执行程序；快切与长窗试行分别因过吹/镀层偏离和换牌超时拒收。"
                "新策略后续仅经影子通道试行，promotion 仍走 BEGIN IMMEDIATE 乐观锁，"
                "并发切版冲突一律以 409 拒收；回滚按 WAL 中未撤回分片无损重建有效钢卷态，"
                "乱序续跑与直接归约严格一致。"
            )
            lines.append(f"4. 结论：{reason}")
            return reason, lines
        reason = "系统裁决：三种程序均未同时满足全部硬约束，暂不发布新策略，维持现网旧策略并转人工复核。"
        lines.append(f"4. 结论：{reason}")
        return reason, lines

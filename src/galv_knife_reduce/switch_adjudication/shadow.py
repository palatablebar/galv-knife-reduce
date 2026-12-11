"""Dual-version shadow trial channel.

Runs a candidate air-knife policy through the real intake -> alignment -> shard
reduction -> dross gate -> parameter step pipeline on PRIVATE accumulators. It
never reads or mutates the live coordinator's stepper, merged summary, or WAL
active state; the only side effect (when invoked through the coordinator) is an
append-only ``SHADOW_TRIAL`` audit row.
"""

from __future__ import annotations

from typing import Any, Sequence

from ..airknife_shard_agg.facade import AirKnifeShardAggregator
from ..coating_param_step.facade import CoatingParamStepper
from ..dross_anomaly_gate.facade import DrossAnomalyGate
from ..galv_policy_store.dto import GalvPolicyVersion
from ..strip_coil_intake.dto import CoilGaugeFrame, IntakeConfig
from ..strip_coil_intake.facade import StripCoilIntakeService
from ..zinc_gauge_align.dto import GaugeAlignConfig
from ..zinc_gauge_align.facade import ZincGaugeAligner
from .dto import ShadowTrialReport


class ShadowTrialRunner:
    """Isolated what-if evaluation of a candidate policy version."""

    def __init__(
        self,
        intake: StripCoilIntakeService | None = None,
        aligner: ZincGaugeAligner | None = None,
        aggregator: AirKnifeShardAggregator | None = None,
        dross_gate: DrossAnomalyGate | None = None,
    ) -> None:
        # These services are stateless; sharing them is safe. The stepper and all
        # aggregate state are always constructed fresh inside :meth:`run`.
        self._intake = intake or StripCoilIntakeService()
        self._aligner = aligner or ZincGaugeAligner()
        self._aggregator = aggregator or AirKnifeShardAggregator()
        self._dross_gate = dross_gate or DrossAnomalyGate()

    def _private_pipeline(
        self,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        policy: GalvPolicyVersion,
        micro_batch_size: int,
        shadow_tag: str,
    ) -> dict[str, Any]:
        intake_res = self._intake.ingest_frames(frames, IntakeConfig(watermark_ms=watermark_ms))
        align_cfg = GaugeAlignConfig(
            policy_version=policy.version,
            target_gsm=policy.target_gsm,
            baseline_offset_gsm=policy.baseline_offset_gsm,
            pressure_nominal_kpa=policy.pressure_nominal_kpa,
            gap_nominal_mm=policy.gap_nominal_mm,
        )
        align_res = self._aligner.align_frames(intake_res.canonical_frames, align_cfg)
        points = list(align_res.points)

        shards = []
        stepper = CoatingParamStepper(policy_version=policy.version)
        step = None
        step_index = 0
        for start in range(0, len(points), max(1, micro_batch_size)):
            chunk = points[start : start + max(1, micro_batch_size)]
            shard = self._aggregator.reduce_aligned_points(
                chunk,
                shard_id=f"{shadow_tag}-mb-{step_index}",
                policy_version=policy.version,
                pressure_nominal_kpa=policy.pressure_nominal_kpa,
            )
            shards.append(shard)
            stepper.accumulate_shard(shard, policy)
            step = stepper.commit_step(policy)
            step_index += 1

        if shards:
            merged = self._aggregator.merge_batches(
                shards, merged_shard_id=f"{shadow_tag}-merged", policy_version=policy.version
            )
        else:
            merged = self._aggregator.reduce_frames(
                [], shard_id=f"{shadow_tag}-merged", policy_version=policy.version
            )

        dross = self._dross_gate.evaluate_coils(intake_res.canonical_frames, merged, policy)
        return {
            "intake": intake_res,
            "merged": merged,
            "step": step,
            "param_state": stepper.snapshot().to_dict(),
            "quarantined": list(dross.quarantined_coils),
            "micro_batches": step_index,
        }

    @staticmethod
    def _zone_metric_map(result: dict[str, Any]) -> dict[int, dict[str, float]]:
        merged = result["merged"]
        return {
            z: {
                "mean_gsm": round(snap.mean_gsm, 6),
                "variance_gsm": round(snap.variance_gsm, 6),
                "mean_pressure_kpa": round(snap.mean_pressure_kpa, 6),
                "mean_gap_residual_mm": round(snap.mean_gap_residual_mm, 6),
                "count": snap.count,
            }
            for z, snap in merged.snapshots().items()
        }

    def run(
        self,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        candidate: GalvPolicyVersion,
        baseline_policy: GalvPolicyVersion | None = None,
        micro_batch_size: int = 8,
    ) -> ShadowTrialReport:
        """Evaluate candidate in isolation and optionally compare against baseline."""
        candidate_result = self._private_pipeline(
            frames, watermark_ms, candidate, micro_batch_size, f"shadow-v{candidate.version}"
        )

        comparison: dict[str, Any] = {"candidate_vs_baseline": None}
        baseline_version = baseline_policy.version if baseline_policy is not None else None
        if baseline_policy is not None and baseline_policy.version != candidate.version:
            baseline_result = self._private_pipeline(
                frames, watermark_ms, baseline_policy, micro_batch_size,
                f"shadow-base-v{baseline_policy.version}",
            )
            cand_zones = self._zone_metric_map(candidate_result)
            base_zones = self._zone_metric_map(baseline_result)
            zone_deltas: dict[str, dict[str, float]] = {}
            for z_key in sorted(set(cand_zones) | set(base_zones)):
                cz = cand_zones.get(z_key, {})
                bz = base_zones.get(z_key, {})
                zone_deltas[str(z_key)] = {
                    "candidate_mean_gsm": cz.get("mean_gsm"),
                    "baseline_mean_gsm": bz.get("mean_gsm"),
                    "mean_gsm_delta": round(
                        float(cz.get("mean_gsm", 0.0)) - float(bz.get("mean_gsm", 0.0)), 6
                    ),
                }
            cand_merged = candidate_result["merged"]
            base_merged = baseline_result["merged"]
            cand_target_err = self._target_error(cand_merged, candidate.target_gsm)
            base_target_err = self._target_error(base_merged, baseline_policy.target_gsm)
            comparison["candidate_vs_baseline"] = {
                "baseline_policy_version": baseline_policy.version,
                "zone_mean_deltas": zone_deltas,
                "candidate_mean_abs_target_error_gsm": round(cand_target_err, 6),
                "baseline_mean_abs_target_error_gsm": round(base_target_err, 6),
                "candidate_digest": cand_merged.digest,
                "baseline_digest": base_merged.digest,
                "candidate_param_state": candidate_result["param_state"],
                "baseline_param_state": baseline_result["param_state"],
            }

        merged = candidate_result["merged"]
        return ShadowTrialReport(
            candidate_policy_version=candidate.version,
            baseline_policy_version=baseline_version,
            frame_count=len(frames),
            active_count=int(candidate_result["intake"].active_count),
            shadow_shard_id=f"shadow-v{candidate.version}-merged",
            shadow_digest=merged.digest,
            total_active_count=merged.total_active_count,
            zone_snapshots={str(z): snap.to_dict() for z, snap in merged.snapshots().items()},
            param_state=candidate_result["param_state"],
            quarantined_coils=tuple(candidate_result["quarantined"]),
            micro_batches=int(candidate_result["micro_batches"]),
            comparison=comparison,
            isolated=True,
        )

    @staticmethod
    def _target_error(merged: Any, target_gsm: float) -> float:
        zones = list(merged.snapshots().values())
        if not zones:
            return 0.0
        weighted = sum(snap.count * abs(snap.mean_gsm - target_gsm) for snap in zones)
        total_count = sum(snap.count for snap in zones) or 1
        return weighted / total_count

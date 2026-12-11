"""Top-level coordinator wiring all galvanizing reduction subpackages."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from typing import Any, Sequence

from .airknife_shard_agg.dto import ShardAggregateBatch
from .airknife_shard_agg.facade import AirKnifeShardAggregator
from .coating_param_step.facade import CoatingParamStepper
from .coating_parity_suite.facade import CoatingParitySuite
from .dross_anomaly_gate.facade import DrossAnomalyGate
from .galv_policy_store.dto import CoilShardCommit, GalvPolicyVersion
from .galv_policy_store.facade import GalvPolicyStore
from .strip_coil_intake.dto import CoilGaugeFrame, IntakeConfig
from .strip_coil_intake.facade import StripCoilIntakeService
from .switch_adjudication.dto import (
    EVENT_SHADOW_TRIAL,
    EVENT_SWITCH_ADJUDICATION,
    SwitchAcceptanceReport,
    SwitchVerdict,
)
from .switch_adjudication.simulator import GradeSwitchAdjudicator
from .switch_adjudication.acceptance import SwitchAcceptanceReplay
from .switch_adjudication.shadow import ShadowTrialRunner
from .zinc_gauge_align.dto import GaugeAlignConfig
from .zinc_gauge_align.facade import ZincGaugeAligner


@dataclass(frozen=True)
class BuiltShardPipeline:
    """Result of running intake -> alignment -> reduction -> dross gate for one shard."""

    intake_res: Any
    align_res: Any
    shard_agg: ShardAggregateBatch
    dross_report: Any


class GalvanizingCoordinator:
    """Orchestrates intake, alignment, shard reduction, dross gating, parameter step, and WAL store."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._store = GalvPolicyStore(db_path=db_path)
        self._intake = StripCoilIntakeService()
        self._aligner = ZincGaugeAligner()
        self._aggregator = AirKnifeShardAggregator()
        self._dross_gate = DrossAnomalyGate()
        self._parity_suite = CoatingParitySuite()
        self._shadow_runner = ShadowTrialRunner(
            intake=self._intake,
            aligner=self._aligner,
            aggregator=self._aggregator,
            dross_gate=self._dross_gate,
        )

        # Serializes coordinator-level state transitions (submit / switch / rollback /
        # retract / rebuild) so concurrent切版 requests cannot interleave the WAL
        # optimistic-lock transition with the in-memory effective coil state.
        self._state_lock = threading.RLock()
        self._last_verdict: SwitchVerdict | None = None

        active_policy = self._store.get_active_policy()
        self._stepper = CoatingParamStepper(policy_version=active_policy.version)
        self._committed_shards: dict[str, ShardAggregateBatch] = {}
        self._merged_batch = self._aggregator.reduce_frames(
            [],
            shard_id="active-merged",
            policy_version=active_policy.version,
        )
        # Restore the effective coil state from WAL non-retracted shards so that a
        # rollback (or process restart) never loses un-retracted coil summaries.
        self._restore_effective_state_locked(active_policy)

    @property
    def store(self) -> GalvPolicyStore:
        return self._store

    @staticmethod
    def _align_config_from_policy(policy: GalvPolicyVersion) -> GaugeAlignConfig:
        return GaugeAlignConfig(
            policy_version=policy.version,
            target_gsm=policy.target_gsm,
            baseline_offset_gsm=policy.baseline_offset_gsm,
            pressure_nominal_kpa=policy.pressure_nominal_kpa,
            gap_nominal_mm=policy.gap_nominal_mm,
        )

    def build_shard_aggregate(
        self,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        shard_id: str = "shard-0",
        policy: GalvPolicyVersion | None = None,
    ) -> BuiltShardPipeline:
        """Run the stateless intake/align/reduce/dross pipeline for one shard."""
        active_policy = policy or self._store.get_active_policy()
        intake_res = self._intake.ingest_frames(frames, IntakeConfig(watermark_ms=watermark_ms))
        align_cfg = self._align_config_from_policy(active_policy)
        align_res = self._aligner.align_frames(intake_res.canonical_frames, align_cfg)

        shard_agg = self._aggregator.reduce_aligned_points(
            align_res.points,
            shard_id=shard_id,
            policy_version=active_policy.version,
            pressure_nominal_kpa=active_policy.pressure_nominal_kpa,
        )
        dross_report = self._dross_gate.evaluate_coils(
            intake_res.canonical_frames,
            shard_agg,
            active_policy,
        )
        return BuiltShardPipeline(intake_res, align_res, shard_agg, dross_report)

    @staticmethod
    def _shard_batch_from_row(row: CoilShardCommit) -> ShardAggregateBatch:
        """Rehydrate a full shard aggregate from its WAL payload (exact moments preferred)."""
        try:
            payload = json.loads(row.payload_json or "{}")
        except (json.JSONDecodeError, TypeError):
            payload = {}
        batch = ShardAggregateBatch.from_payload(payload if isinstance(payload, dict) else {})
        # The WAL row is the authoritative version/shard identity.
        return ShardAggregateBatch(
            shard_id=row.shard_id if batch.shard_id in ("rehydrated", "empty-rehydrated") else batch.shard_id,
            policy_version=row.policy_version,
            total_active_count=row.active_count or batch.total_active_count,
            zone_states=batch.zone_states,
            digest=row.digest or batch.digest,
        )

    def _restore_effective_state_locked(
        self,
        policy: GalvPolicyVersion,
    ) -> dict[str, Any]:
        """Rebuild ``_committed_shards`` and ``_merged_batch`` from active WAL shards."""
        rows = self._store.list_active_shards(policy_version=policy.version)
        restored: dict[str, ShardAggregateBatch] = {}
        batches: list[ShardAggregateBatch] = []
        for row in rows:
            batch = self._shard_batch_from_row(row)
            restored[row.batch_id] = batch
            if batch.zone_states:
                batches.append(batch)
        if batches:
            merged = self._aggregator.merge_batches(
                batches,
                merged_shard_id="active-merged",
                policy_version=policy.version,
            )
        else:
            merged = self._aggregator.reduce_frames(
                [],
                shard_id="active-merged",
                policy_version=policy.version,
            )
        self._committed_shards = restored
        self._merged_batch = merged
        return {
            "active_policy_version": policy.version,
            "restored_shard_count": len(rows),
            "restored_batch_count": len(batches),
            "merged_active_count": merged.total_active_count,
            "merged_digest": merged.digest,
        }

    def rebuild_effective_state(self) -> dict[str, Any]:
        """Public idempotent reconciliation: rebuild effective coil state from WAL."""
        with self._state_lock:
            policy = self._store.get_active_policy()
            info = self._restore_effective_state_locked(policy)
            return info

    def _live_fingerprint(self) -> dict[str, Any]:
        """O(1) fingerprint of live control/summary state for shadow isolation proof."""
        with self._state_lock:
            active = self._store.get_active_policy()
            return {
                "active_policy_version": active.version,
                "merged_digest": self._merged_batch.digest,
                "merged_active_count": self._merged_batch.total_active_count,
                "param_state": self._stepper.snapshot().to_dict(),
            }

    def submit_coil_batch(
        self,
        batch_id: str,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        shard_id: str = "shard-0",
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        """Run full galvanizing batch pipeline and atomically commit shard under active policy."""
        with self._state_lock:
            policy = self._store.get_active_policy()
            target_expected = policy.version if expected_version is None else int(expected_version)

            built = self.build_shard_aggregate(
                frames, watermark_ms, shard_id=shard_id, policy=policy
            )
            intake_res = built.intake_res
            shard_agg = built.shard_agg
            dross_report = built.dross_report

            commit = CoilShardCommit(
                batch_id=batch_id,
                shard_id=shard_id,
                policy_version=policy.version,
                watermark_ms=watermark_ms,
                active_count=shard_agg.total_active_count,
                quarantined_count=len(dross_report.quarantined_coils),
                digest=shard_agg.digest,
                payload_json=json.dumps(
                    {
                        "shard": shard_agg.to_dict(),
                        "shard_state": shard_agg.to_state_dict(),
                        "quarantined_coils": list(dross_report.quarantined_coils),
                        "future_blocked": intake_res.future_blocked_count,
                        "masked_count": intake_res.masked_count,
                    }
                ),
                committed_ts_ms=int(time.time() * 1000),
            )
            outcome = self._store.commit_batch_shard(commit, expected_version=target_expected)

            step_result_dict: dict[str, Any] | None = None
            if outcome.applied:
                self._committed_shards[batch_id] = shard_agg
                self._merged_batch = self._aggregator.merge_batches(
                    [self._merged_batch, shard_agg],
                    merged_shard_id="active-merged",
                    policy_version=policy.version,
                )
                self._stepper.accumulate_shard(shard_agg, policy)
                step_result_dict = self._stepper.commit_step(policy).to_dict()
            elif outcome.idempotent_replay and batch_id not in self._committed_shards:
                # Replay after a local-state gap (e.g. reopened store): rehydrate the
                # committed shard so continuation stays consistent.
                stored_batch = self._shard_batch_from_row(outcome.commit)
                if stored_batch.policy_version == self._merged_batch.policy_version:
                    self._committed_shards[batch_id] = stored_batch
                    self._merged_batch = self._aggregator.merge_batches(
                        [self._merged_batch, stored_batch],
                        merged_shard_id="active-merged",
                        policy_version=self._merged_batch.policy_version,
                    )

            return {
                "batch_id": batch_id,
                "applied": outcome.applied,
                "idempotent_replay": outcome.idempotent_replay,
                "policy_version": policy.version,
                "watermark_ms": watermark_ms,
                "active_count": intake_res.active_count,
                "future_blocked_count": intake_res.future_blocked_count,
                "masked_count": intake_res.masked_count,
                "quarantined_coils": list(dross_report.quarantined_coils),
                "shard_digest": shard_agg.digest,
                "merged_digest": self._merged_batch.digest,
                "zone_snapshots": {
                    str(z): snap.to_dict() for z, snap in self._merged_batch.snapshots().items()
                },
                "param_step": step_result_dict,
            }

    def retract_batch(
        self,
        batch_id: str,
        reason: str = "late-coil-retraction",
    ) -> dict[str, Any]:
        """Retract a committed shard in WAL store and remove its exact aggregate contribution."""
        with self._state_lock:
            retracted_row = self._store.retract_shard(batch_id, reason=reason)
            removed_shard = self._committed_shards.pop(batch_id, None)
            if removed_shard is not None and removed_shard.policy_version == self._merged_batch.policy_version:
                self._merged_batch = self._aggregator.retract_batch(
                    self._merged_batch,
                    removed_shard,
                    merged_shard_id="active-merged",
                )
            return {
                "batch_id": batch_id,
                "retracted": retracted_row.retracted,
                "policy_version": retracted_row.policy_version,
                "remaining_active_count": self._merged_batch.total_active_count,
                "merged_digest": self._merged_batch.digest,
            }

    def publish_policy(
        self,
        policy: GalvPolicyVersion,
        expected_version: int,
    ) -> dict[str, Any]:
        """Switch to a new policy version and isolate stale parameter accumulators."""
        with self._state_lock:
            activated = self._store.publish_policy(policy, expected_version=expected_version)
            param_state = self._stepper.reset_for_policy(activated)
            restore_info = self._restore_effective_state_locked(activated)
            return {
                "active_policy": activated.to_dict(),
                "param_state": param_state.to_dict(),
                "state_restore": restore_info,
            }

    def rollback_policy(
        self,
        target_version: int,
        expected_version: int | None = None,
        reason: str = "operator-rollback",
    ) -> dict[str, Any]:
        """Roll back active policy and restore the target version's effective coil state."""
        with self._state_lock:
            current = self._store.get_active_policy()
            expected = current.version if expected_version is None else int(expected_version)
            rolled = self._store.rollback_policy(
                target_version=target_version,
                expected_version=expected,
                reason=reason,
            )
            param_state = self._stepper.reset_for_policy(rolled)
            # Critical fix: do NOT wipe un-retracted coil summaries. Rebuild the
            # effective aggregate from WAL shards of the rolled-back version.
            restore_info = self._restore_effective_state_locked(rolled)
            return {
                "rolled_back_from": current.version,
                "active_policy": rolled.to_dict(),
                "param_state": param_state.to_dict(),
                "state_restore": restore_info,
            }

    def run_shadow_trial(
        self,
        candidate: GalvPolicyVersion,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        *,
        micro_batch_size: int = 8,
        record_audit: bool = True,
    ) -> dict[str, Any]:
        """Evaluate a candidate policy on a private shadow channel without touching live state."""
        before = self._live_fingerprint()
        baseline = self._store.get_active_policy()
        report = self._shadow_runner.run(
            frames,
            watermark_ms,
            candidate,
            baseline_policy=baseline,
            micro_batch_size=micro_batch_size,
        )
        after = self._live_fingerprint()
        isolated = before == after

        result = report.to_dict()
        result["live_isolation"] = {
            "isolated": isolated,
            "before": before,
            "after": after,
        }
        audit_row_id: int | None = None
        if record_audit:
            row = self._store.append_audit_event(
                EVENT_SHADOW_TRIAL,
                f"shadow-v{candidate.version}",
                candidate.version,
                {
                    "shadow_digest": report.shadow_digest,
                    "active_count": report.active_count,
                    "isolated": isolated,
                    "baseline_version": baseline.version,
                    "micro_batches": report.micro_batches,
                },
            )
            audit_row_id = row.row_id
        result["audit_row_id"] = audit_row_id
        return result

    def adjudicate_grade_switch(
        self,
        config: Any | None = None,
        old_policy: GalvPolicyVersion | None = None,
        candidate_policy: GalvPolicyVersion | None = None,
        *,
        record_audit: bool = True,
    ) -> dict[str, Any]:
        """Run the deterministic three-procedure adjudication and record the conclusion."""
        adjudicator = GradeSwitchAdjudicator(config=config)
        verdict = adjudicator.evaluate(old_policy, candidate_policy)
        audit_row_id: int | None = None
        if record_audit:
            row = self._store.append_audit_event(
                EVENT_SWITCH_ADJUDICATION,
                f"verdict-{verdict.selected_mode or 'none'}",
                verdict.candidate_policy_version,
                {
                    "selected_mode": verdict.selected_mode,
                    "passed": verdict.all_constraints_passed,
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
                },
            )
            audit_row_id = row.row_id
        if audit_row_id is not None:
            from dataclasses import replace

            verdict = replace(verdict, audit_row_id=audit_row_id)
        self._last_verdict = verdict
        return verdict.to_dict()

    def get_last_verdict(self) -> dict[str, Any] | None:
        return self._last_verdict.to_dict() if self._last_verdict is not None else None

    def run_switch_acceptance(self) -> SwitchAcceptanceReport:
        """Execute the full narrative acceptance replay against this coordinator."""
        return SwitchAcceptanceReplay().run(self)

    # --- descriptive aliases for the phase-2 switch adjudication surface -------
    def adjudicate_switch(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`adjudicate_grade_switch`."""
        return self.adjudicate_grade_switch(*args, **kwargs)

    def run_verdict(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`adjudicate_grade_switch`."""
        return self.adjudicate_grade_switch(*args, **kwargs)

    def grade_switch_verdict(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`adjudicate_grade_switch`."""
        return self.adjudicate_grade_switch(*args, **kwargs)

    def shadow_tryout(self, candidate: GalvPolicyVersion, frames: Sequence[CoilGaugeFrame],
                      watermark_ms: int, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`run_shadow_trial`."""
        return self.run_shadow_trial(candidate, frames, watermark_ms, **kwargs)

    def run_canary_trial(self, candidate: GalvPolicyVersion, frames: Sequence[CoilGaugeFrame],
                         watermark_ms: int, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`run_shadow_trial`."""
        return self.run_shadow_trial(candidate, frames, watermark_ms, **kwargs)

    def restore_coil_state(self) -> dict[str, Any]:
        """Alias for :meth:`rebuild_effective_state`."""
        return self.rebuild_effective_state()

    def rehydrate_coil_state(self) -> dict[str, Any]:
        """Alias for :meth:`rebuild_effective_state`."""
        return self.rebuild_effective_state()

    def get_policy_status(self) -> dict[str, Any]:
        active = self._store.get_active_policy()
        return {
            "active_policy": active.to_dict(),
            "available_versions": [p.version for p in self._store.list_policies()],
            "param_state": self._stepper.snapshot().to_dict(),
            "merged_state": self._merged_batch.to_dict(),
        }

    def get_audit_report(self, limit: int = 50) -> dict[str, Any]:
        active = self._store.get_active_policy()
        shards = self._store.list_active_shards()
        rows = self._store.list_audit_rows(limit=limit)
        return {
            "active_policy_version": active.version,
            "active_shard_count": len(shards),
            "active_shards": [s.to_dict() for s in shards],
            "audit_rows": [r.to_dict() for r in rows],
        }

    def run_demo(self) -> dict[str, Any]:
        """Execute full synthetic galvanizing pipeline and five-regime parity verification."""
        frames = self._intake.generate_synthetic_coil_frames(
            num_coils=6,
            zones_per_coil=6,
            frames_per_zone=4,
            include_anomalies=True,
        )
        watermark_ms = max(f.ts_ms for f in frames) - 50
        batch_summary = self.submit_coil_batch(
            batch_id="demo-cgl-batch-001",
            frames=frames,
            watermark_ms=watermark_ms,
            shard_id="shard-demo",
        )
        policy = self._store.get_active_policy()
        parity = self._parity_suite.verify_five_regime_parity(
            frames=frames,
            policy=policy,
            watermark_ms=watermark_ms,
        )
        return {
            "mode": "demo",
            "active_policy_version": policy.version,
            "watermark_ms": watermark_ms,
            "active_count": batch_summary["active_count"],
            "future_blocked_count": batch_summary["future_blocked_count"],
            "masked_count": batch_summary["masked_count"],
            "quarantined_coils": batch_summary["quarantined_coils"],
            "checkpoint_digest": batch_summary["merged_digest"],
            "parity_passed": parity.passed,
            "parity_max_delta": parity.overall_max_delta,
            "zone_count": len(batch_summary["zone_snapshots"]),
        }

    def run_fault_replay(self) -> dict[str, Any]:
        """Run five-regime parity plus concurrent version switch, retraction, and rollback replay."""
        frames = self._intake.generate_synthetic_coil_frames(
            num_coils=8,
            zones_per_coil=6,
            frames_per_zone=4,
            include_anomalies=True,
        )
        watermark_ms = max(f.ts_ms for f in frames) + 100
        policy = self._store.get_active_policy()
        parity = self._parity_suite.verify_five_regime_parity(
            frames=frames,
            policy=policy,
            watermark_ms=watermark_ms,
        )
        fault = self._parity_suite.run_fault_replay(frames=frames, watermark_ms=watermark_ms)
        return {
            "mode": "fault-replay",
            "passed": parity.passed and fault.passed,
            "parity": parity.to_dict(),
            "fault_replay": fault.to_dict(),
        }

    def run_benchmark(self, items: int = 480, batch_size: int = 48) -> dict[str, Any]:
        report = self._parity_suite.run_linear_memory_benchmark(
            num_items=items,
            batch_size=batch_size,
        )
        return {"mode": "bench", **report.to_dict()}

    def close(self) -> None:
        self._store.close()

"""End-to-end acceptance replay encoding every clause of the switch task.

The replay drives a real :class:`GalvanizingCoordinator` through the incident
sequence (strict thin-edge cut-in -> deviation/over-blow evidence -> rollback ->
effective coil-state restoration -> out-of-order continuation -> retraction) and
a threaded concurrent switch race, then binds the deterministic verdict and the
shadow trial evidence into one :class:`SwitchAcceptanceReport`.
"""

from __future__ import annotations

import random
import threading
import time
from typing import Any

from ..airknife_shard_agg.dto import ShardAggregateBatch
from ..galv_policy_store.dto import GalvPolicyVersion, OptimisticVersionConflictError
from ..strip_coil_intake.facade import StripCoilIntakeService
from .dto import AcceptanceCheck, SwitchAcceptanceReport, SwitchVerdict
from .shadow import ShadowTrialRunner
from .simulator import GradeSwitchAdjudicator, default_candidate_policy


def max_batch_delta(baseline: ShardAggregateBatch, candidate: ShardAggregateBatch) -> tuple[float, float]:
    """Max mean/variance absolute delta over shared zones (counts must match)."""
    if set(baseline.zone_states.keys()) != set(candidate.zone_states.keys()):
        return float("inf"), float("inf")
    max_mean = max_var = 0.0
    for z_idx, base_acc in baseline.zone_states.items():
        cand_acc = candidate.zone_states[z_idx]
        if base_acc.count != cand_acc.count:
            return float("inf"), float("inf")
        max_mean = max(max_mean, abs(base_acc.mean_gsm - cand_acc.mean_gsm))
        max_var = max(max_var, abs(base_acc.variance_gsm - cand_acc.variance_gsm))
    return max_mean, max_var


def _light_policy(version: int, name: str) -> GalvPolicyVersion:
    return GalvPolicyVersion(
        version=version,
        policy_name=name,
        target_gsm=120.0,
        baseline_offset_gsm=120.0,
        pressure_nominal_kpa=34.0,
        gap_nominal_mm=1.15,
        dross_z_threshold=2.75,
        step_lr=0.08,
        grad_clip=0.45,
        decay_factor=0.92,
        created_ts_ms=1_700_000_900_000 + version,
    )


class SwitchAcceptanceReplay:
    """Runs the full narrative acceptance scenario against a coordinator."""

    def __init__(
        self,
        adjudicator: GradeSwitchAdjudicator | None = None,
        shadow_runner: ShadowTrialRunner | None = None,
        seed: int = 20261210,
    ) -> None:
        self._adjudicator = adjudicator or GradeSwitchAdjudicator()
        self._shadow_runner = shadow_runner or ShadowTrialRunner()
        self._seed = seed
        self._intake = StripCoilIntakeService()

    def run(self, coordinator: Any) -> SwitchAcceptanceReport:
        checks: list[AcceptanceCheck] = []
        evidence: dict[str, Any] = {}

        def record(name: str, passed: bool, **detail: Any) -> bool:
            checks.append(AcceptanceCheck(name=name, passed=bool(passed), detail=detail))
            return bool(passed)

        # 0) Deterministic adjudication over the three procedures.
        verdict: SwitchVerdict = self._adjudicator.evaluate()
        mode_by_name = {m.mode: m for m in verdict.modes}
        fast = mode_by_name["fast_cut"]
        long_w = mode_by_name["long_window"]
        adaptive = mode_by_name["adaptive_gated"]
        evidence["verdict_summary"] = verdict.to_dict()

        record(
            "incident_fast_cut_reproduces_deviation_and_overblow",
            (not fast.coating_compliant) and (not fast.overblow_compliant),
            fast_mode=fast.to_dict(),
            reason="fast cut must reproduce coating deviation and frequent over-blow",
        )
        record(
            "long_window_stabilizes_coating_but_exceeds_switch_budget",
            long_w.coating_compliant and long_w.overblow_compliant
            and not long_w.time_within_baseline,
            long_window_mode=long_w.to_dict(),
        )
        record(
            "adjudication_selects_adaptive_gated_dual_quality",
            verdict.selected_mode == "adaptive_gated" and adaptive.feasible
            and adaptive.coating_compliant and adaptive.overblow_compliant,
            selected_mode=verdict.selected_mode,
            selection_reason=verdict.selection_reason,
        )
        record(
            "switch_time_within_live_baseline",
            adaptive.time_within_baseline
            and verdict.time_budget_passed
            and adaptive.switch_duration_ms <= verdict.config.baseline_switch_ms + 1e-9,
            switch_duration_ms=adaptive.switch_duration_ms,
            baseline_switch_ms=verdict.config.baseline_switch_ms,
        )
        mem_probe = verdict.memory_probe
        record(
            "airknife_peak_memory_holds_live_limit",
            verdict.memory_gate_passed
            and adaptive.memory_within_limit
            and float(mem_probe.get("peak_2n_kib", 0.0)) <= verdict.config.peak_memory_limit_kib,
            memory_probe=mem_probe,
            mode_peak_kib=adaptive.memory_peak_kib,
            limit_kib=verdict.config.peak_memory_limit_kib,
        )

        # Persist the adjudication through the coordinator audit stream as well.
        try:
            coordinator.adjudicate_grade_switch()
            adjudication_audit = True
        except Exception as exc:  # pragma: no cover - defensive reporting
            adjudication_audit = False
            evidence["adjudication_audit_error"] = repr(exc)
        record("verdict_recorded_in_wal_audit", adjudication_audit)

        # 1) Shadow trial must not disturb live pressure/summaries.
        shadow_frames = self._intake.generate_synthetic_coil_frames(
            num_coils=5, zones_per_coil=6, frames_per_zone=4, include_anomalies=True,
            base_ts_ms=1_700_000_100_000,
        )
        shadow_wm = max(f.ts_ms for f in shadow_frames) + 100
        shadow_result = coordinator.run_shadow_trial(
            default_candidate_policy(), shadow_frames, shadow_wm
        )
        isolation = shadow_result.get("live_isolation", {})
        record(
            "shadow_trial_does_not_disturb_live_pressure_or_summary",
            bool(shadow_result.get("isolated")) and bool(isolation.get("isolated")),
            shadow_digest=shadow_result.get("shadow_digest"),
            live_before=isolation.get("before"),
            live_after=isolation.get("after"),
            comparison=shadow_result.get("comparison"),
        )
        evidence["shadow_trial"] = shadow_result

        # 2) Seed the LIVE v1 state with four shards submitted in shuffled order.
        frames_v1 = self._intake.generate_synthetic_coil_frames(
            num_coils=6, zones_per_coil=6, frames_per_zone=4, include_anomalies=True,
            base_ts_ms=1_700_000_000_000,
        )
        wm_v1 = max(f.ts_ms for f in frames_v1) + 100
        buckets_v1 = self._intake.partition_by_shard(frames_v1, num_shards=4)
        order = list(range(len(buckets_v1)))
        random.Random(self._seed).shuffle(order)

        refs_v1: dict[str, ShardAggregateBatch] = {}
        for idx in order:
            bucket = buckets_v1[idx]
            batch_id = f"accept-v1-{idx}"
            built = coordinator.build_shard_aggregate(bucket, wm_v1, shard_id=f"shard-{idx}")
            refs_v1[batch_id] = built.shard_agg
            submit_res = coordinator.submit_coil_batch(
                batch_id, bucket, wm_v1, shard_id=f"shard-{idx}", expected_version=1
            )
            if not submit_res.get("applied"):
                raise RuntimeError(f"seed batch {batch_id} was not applied: {submit_res}")

        live_before_incident = coordinator.get_policy_status()
        expected_v1_digest = live_before_incident["merged_state"]["digest"]
        expected_v1_count = live_before_incident["merged_state"]["total_active_count"]
        ref_v1_canonical = coordinator._aggregator.merge_batches(
            [refs_v1[f"accept-v1-{i}"] for i in range(4)],
            merged_shard_id="active-merged",
            policy_version=1,
        )
        delta_seed = max_batch_delta(coordinator._merged_batch, ref_v1_canonical)
        record(
            "shuffled_seed_matches_canonical_reduction",
            coordinator._merged_batch.total_active_count == ref_v1_canonical.total_active_count
            and max(delta_seed) <= 1e-12,
            max_mean_delta=delta_seed[0], max_var_delta=delta_seed[1],
            merged_digest=coordinator._merged_batch.digest,
            reference_digest=ref_v1_canonical.digest,
            submission_order=order,
        )

        # 3) Incident: publish the strict thin-edge v2 and commit un-retracted trial shards.
        candidate = default_candidate_policy()
        pub = coordinator.publish_policy(candidate, expected_version=1)
        frames_v2 = self._intake.generate_synthetic_coil_frames(
            num_coils=3, zones_per_coil=6, frames_per_zone=4, include_anomalies=True,
            base_ts_ms=1_700_000_200_000,
        )
        wm_v2 = max(f.ts_ms for f in frames_v2) + 100
        buckets_v2 = self._intake.partition_by_shard(frames_v2, num_shards=2)
        v2_batch_ids: list[str] = []
        for idx, bucket in enumerate(buckets_v2):
            bid = f"accept-v2-{idx}"
            coordinator.submit_coil_batch(bid, bucket, wm_v2, shard_id=f"shard-v2-{idx}")
            v2_batch_ids.append(bid)
        active_during_incident = coordinator.store.get_active_policy().version
        unretracted_v2_rows = coordinator.store.list_active_shards(policy_version=2)

        # 4) Roll back to v1: the coordinator must rebuild the effective v1 coil state
        #    from WAL rows instead of wiping the un-retracted summaries (the data-loss bug).
        t0 = time.perf_counter()
        rollback = coordinator.rollback_policy(target_version=1, expected_version=2,
                                              reason="acceptance-incident-rollback")
        rollback_elapsed_ms = (time.perf_counter() - t0) * 1000.0
        restored_status = coordinator.get_policy_status()
        restored_merged = coordinator._merged_batch
        delta_restore = max_batch_delta(restored_merged, ref_v1_canonical)
        active_v1_rows = coordinator.store.list_active_shards(policy_version=1)
        record(
            "rollback_restores_effective_coil_state",
            rollback["active_policy"]["version"] == 1
            and restored_status["active_policy"]["version"] == 1
            and restored_merged.total_active_count == expected_v1_count
            and max(delta_restore) <= 1e-12
            and restored_merged.digest == expected_v1_digest,
            expected_digest=expected_v1_digest,
            restored_digest=restored_merged.digest,
            expected_count=expected_v1_count,
            restored_count=restored_merged.total_active_count,
            restore_info=rollback.get("state_restore"),
            max_mean_delta=delta_restore[0], max_var_delta=delta_restore[1],
            rollback_elapsed_ms=round(rollback_elapsed_ms, 3),
        )
        record(
            "unretracted_coil_shards_remain_in_wal_after_rollback",
            {r.batch_id for r in active_v1_rows} == {f"accept-v1-{i}" for i in range(4)}
            and {r.batch_id for r in unretracted_v2_rows} == set(v2_batch_ids)
            and len(coordinator.store.list_active_shards()) == 6,
            active_v1_batch_ids=[r.batch_id for r in active_v1_rows],
            active_v2_batch_ids=[r.batch_id for r in unretracted_v2_rows],
            active_total=len(coordinator.store.list_active_shards()),
        )

        # 5) Out-of-order continuation after restoration must stay equivalent.
        frames_more = self._intake.generate_synthetic_coil_frames(
            num_coils=3, zones_per_coil=6, frames_per_zone=4, include_anomalies=False,
            base_ts_ms=1_700_000_300_000,
        )
        wm_more = max(f.ts_ms for f in frames_more) + 100
        buckets_more = self._intake.partition_by_shard(frames_more, num_shards=2)
        more_order = [0, 1]
        random.Random(self._seed + 1).shuffle(more_order)
        refs_more: dict[str, ShardAggregateBatch] = {}
        for idx in more_order:
            bucket = buckets_more[idx]
            bid = f"accept-v1-new-{idx}"
            built = coordinator.build_shard_aggregate(bucket, wm_more, shard_id=f"shard-new-{idx}")
            refs_more[bid] = built.shard_agg
            coordinator.submit_coil_batch(bid, bucket, wm_more, shard_id=f"shard-new-{idx}")

        all_v1_refs = [refs_v1[f"accept-v1-{i}"] for i in range(4)] + [
            refs_more[f"accept-v1-new-{i}"] for i in range(2)
        ]
        ref_all_v1 = coordinator._aggregator.merge_batches(
            all_v1_refs, merged_shard_id="active-merged", policy_version=1
        )
        delta_ooo = max_batch_delta(coordinator._merged_batch, ref_all_v1)
        record(
            "out_of_order_continuation_consistent_after_rollback",
            coordinator._merged_batch.total_active_count == ref_all_v1.total_active_count
            and max(delta_ooo) <= 1e-12,
            max_mean_delta=delta_ooo[0], max_var_delta=delta_ooo[1],
            actual_count=coordinator._merged_batch.total_active_count,
            reference_count=ref_all_v1.total_active_count,
            continuation_order=more_order,
        )

        # 6) Retract a shard that was restored from WAL; exact parity with direct remainder.
        retract_id = "accept-v1-2"
        retract_res = coordinator.retract_batch(retract_id, reason="acceptance-late-coil")
        remaining_refs = [b for bid, b in zip(
            [f"accept-v1-{i}" for i in range(4)] + [f"accept-v1-new-{i}" for i in range(2)],
            all_v1_refs,
        ) if bid != retract_id]
        ref_remaining = coordinator._aggregator.merge_batches(
            remaining_refs, merged_shard_id="direct-remaining", policy_version=1
        )
        delta_retract = max_batch_delta(coordinator._merged_batch, ref_remaining)
        record(
            "retraction_after_restore_matches_direct_remainder",
            retract_res["retracted"] is True
            and retract_res["remaining_active_count"] == ref_remaining.total_active_count
            and max(delta_retract) <= 1e-12,
            retract_batch=retract_id,
            remaining_count=retract_res["remaining_active_count"],
            reference_remaining_count=ref_remaining.total_active_count,
            max_mean_delta=delta_retract[0], max_var_delta=delta_retract[1],
        )

        # 7) Concurrent version-switch race: exactly one switch wins; rest conflict 409-class.
        concurrency = self._run_concurrent_switch_race()
        record(
            "concurrent_switch_conflicts_rejected",
            concurrency["winners"] == 1 and concurrency["conflicts"] == 7
            and concurrency["unexpected"] == 0 and concurrency["final_version"] == concurrency["winner_version"],
            **concurrency,
        )

        # 8) Audit stream retains the new event types.
        audit_events = {row.event_type for row in coordinator.store.list_audit_rows(limit=500)}
        record(
            "shadow_and_adjudication_audit_events_present",
            "SHADOW_TRIAL" in audit_events and "STRATEGY_ADJUDICATION" in audit_events
            and "POLICY_ROLLBACK" in audit_events and "SHARD_RETRACT" in audit_events,
            audit_events=sorted(audit_events),
        )

        # 9) The real air-knife streaming reduction path must itself hold the live memory cap
        #    and keep O(Z) scaling (N vs 2N growth below the project's 3.0 contract).
        bench = coordinator.run_benchmark(items=480, batch_size=48)
        record(
            "live_airknife_streaming_memory_holds_baseline",
            bench["memory_growth_ratio"] < 3.0
            and bench["peak_mem_2n_kib"] <= verdict.config.peak_memory_limit_kib,
            throughput_items_per_sec=bench["throughput_items_per_sec"],
            p95_batch_latency_ms=bench["p95_batch_latency_ms"],
            peak_mem_n_kib=bench["peak_mem_n_kib"],
            peak_mem_2n_kib=bench["peak_mem_2n_kib"],
            memory_growth_ratio=bench["memory_growth_ratio"],
            limit_kib=verdict.config.peak_memory_limit_kib,
        )
        evidence["live_airknife_benchmark"] = bench

        # Extra non-functional timing evidence for the "switch time <= live level" clause.
        t0 = time.perf_counter()
        rebuild_info = coordinator.rebuild_effective_state()
        rebuild_ms = (time.perf_counter() - t0) * 1000.0
        evidence["state_rebuild_wall_ms"] = round(rebuild_ms, 3)
        evidence["state_rebuild"] = rebuild_info
        evidence["incident_active_v2_version"] = active_during_incident
        evidence["v2_unretracted_count"] = len(unretracted_v2_rows)

        passed = all(c.passed for c in checks) and verdict.all_constraints_passed
        return SwitchAcceptanceReport(
            passed=passed,
            verdict=verdict,
            shadow_trial=shadow_result,
            checks=tuple(checks),
            evidence=evidence,
        )

    @staticmethod
    def _run_concurrent_switch_race() -> dict[str, Any]:
        from ..coordinator import GalvanizingCoordinator  # lazy to avoid import cycle

        race = GalvanizingCoordinator(":memory:")
        threads_count = 8
        barrier = threading.Barrier(threads_count)
        outcomes: list[tuple[str, int | None]] = []
        errors: list[str] = []
        outcomes_lock = threading.Lock()

        def worker(index: int) -> None:
            barrier.wait()
            policy = _light_policy(200 + index, f"race-thread-{index}")
            try:
                result = race.publish_policy(policy, expected_version=1)
                with outcomes_lock:
                    outcomes.append(("won", result["active_policy"]["version"]))
            except OptimisticVersionConflictError:
                with outcomes_lock:
                    outcomes.append(("conflict", None))
            except Exception as exc:  # noqa: BLE001 - recorded as failure evidence
                with outcomes_lock:
                    outcomes.append(("error", None))
                    errors.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(i,), name=f"switch-race-{i}")
                   for i in range(threads_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10.0)
        try:
            final_version = race.store.get_active_policy().version
        finally:
            race.close()

        winners = [v for kind, v in outcomes if kind == "won"]
        conflicts = sum(1 for kind, _ in outcomes if kind == "conflict")
        unexpected = sum(1 for kind, _ in outcomes if kind == "error")
        return {
            "threads": threads_count,
            "winners": len(winners),
            "winner_version": winners[0] if winners else None,
            "conflicts": conflicts,
            "unexpected": unexpected,
            "final_version": final_version,
            "outcomes": [{"kind": kind, "version": ver} for kind, ver in outcomes],
            "errors": errors,
        }


def run_switch_acceptance(coordinator: Any) -> SwitchAcceptanceReport:
    """Convenience entry point used by the coordinator and CLI."""
    return SwitchAcceptanceReplay().run(coordinator)

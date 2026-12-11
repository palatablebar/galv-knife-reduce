"""Tests for the grade-switch adjudication, shadow trial, rollback restoration, and verdict CLI/HTTP."""

from __future__ import annotations

import io
import json
import os
import tempfile
import threading
import unittest
from unittest import mock

from galv_knife_reduce import (
    AdjudicationConfig,
    GalvHTTPApplication,
    GalvanizingCoordinator,
    GradeSwitchAdjudicator,
    SwitchMode,
    write_verdict_artifacts,
)
from galv_knife_reduce.cli import run_cli
from galv_knife_reduce.galv_policy_store.dto import (
    GalvPolicyVersion,
    OptimisticVersionConflictError,
)
from galv_knife_reduce.switch_adjudication import (
    SwitchAcceptanceReplay,
    ShadowTrialRunner,
    default_candidate_policy,
    default_old_policy,
    default_procedure_specs,
)
from galv_knife_reduce.switch_adjudication.acceptance import max_batch_delta
from galv_knife_reduce.strip_coil_intake import StripCoilIntakeService


def _light_policy(version: int, name: str = "race-policy") -> GalvPolicyVersion:
    return GalvPolicyVersion(
        version=version,
        policy_name=f"{name}-v{version}",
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


class TestSwitchAdjudicator(unittest.TestCase):
    def setUp(self) -> None:
        self.adjudicator = GradeSwitchAdjudicator()
        self.verdict = self.adjudicator.evaluate()

    def test_default_specs_cover_three_procedures(self) -> None:
        modes = {spec.mode for spec in default_procedure_specs()}
        self.assertEqual(modes, {"fast_cut", "long_window", "adaptive_gated"})

    def test_verdict_selects_adaptive_gated_and_all_gates_pass(self) -> None:
        self.assertEqual(self.verdict.selected_mode, SwitchMode.ADAPTIVE_GATED.value)
        self.assertTrue(self.verdict.all_constraints_passed)
        self.assertTrue(self.verdict.dual_quality_gate_passed)
        self.assertTrue(self.verdict.time_budget_passed)
        self.assertTrue(self.verdict.memory_gate_passed)

        by_mode = {m.mode: m for m in self.verdict.modes}
        fast = by_mode["fast_cut"]
        long_window = by_mode["long_window"]
        adaptive = by_mode["adaptive_gated"]

        # Incident reproduction: fast cut deviates on coating and over-blows frequently.
        self.assertFalse(fast.feasible)
        self.assertFalse(fast.coating_compliant)
        self.assertFalse(fast.overblow_compliant)
        self.assertGreater(fast.overblow_rate, AdjudicationConfig().overblow_rate_max)
        self.assertIn("coating_adhesion", fast.gate_failures)
        self.assertIn("overblow_rate", fast.gate_failures)
        self.assertTrue(fast.time_within_baseline)  # fast is quick by construction

        # Long window stabilizes quality but stretches the grade-change period.
        self.assertTrue(long_window.coating_compliant)
        self.assertTrue(long_window.overblow_compliant)
        self.assertFalse(long_window.time_within_baseline)
        self.assertIn("switch_duration", long_window.gate_failures)
        self.assertGreater(long_window.switch_duration_ms, self.verdict.config.baseline_switch_ms)

        # Selected adaptive procedure meets both quality gates and budgets.
        self.assertTrue(adaptive.feasible)
        self.assertTrue(adaptive.coating_compliant)
        self.assertTrue(adaptive.overblow_compliant)
        self.assertEqual(adaptive.overblow_event_count, 0)
        self.assertTrue(adaptive.time_within_baseline)
        self.assertLessEqual(adaptive.switch_duration_ms, self.verdict.config.baseline_switch_ms + 1e-9)
        self.assertTrue(adaptive.memory_within_limit)

    def test_verdict_conclusion_is_persistable_text(self) -> None:
        self.assertIn("adaptive_gated", self.verdict.conclusion)
        self.assertIn("裁决", self.verdict.conclusion)
        markdown = self.verdict.to_markdown()
        self.assertIn("快切", markdown)
        self.assertIn("长窗", markdown)
        self.assertIn("自适应守卫", markdown)
        payload = self.verdict.to_dict()
        self.assertEqual(payload["selected_mode"], "adaptive_gated")
        self.assertIn("conclusion_lines", payload)

    def test_chinese_mode_aliases_resolve(self) -> None:
        self.assertEqual(SwitchMode.from_any("快切"), SwitchMode.FAST_CUT)
        self.assertEqual(SwitchMode.from_any("长窗试行"), SwitchMode.LONG_WINDOW)
        self.assertEqual(SwitchMode.from_any("自适应守卫"), SwitchMode.ADAPTIVE_GATED)
        self.assertEqual(SwitchMode.from_any("gated-adaptive"), SwitchMode.ADAPTIVE_GATED)
        self.assertIsNone(SwitchMode.from_any("unknown"))

    def test_memory_scaling_is_bounded(self) -> None:
        probe = self.verdict.memory_probe
        self.assertLess(probe["growth_ratio"], self.verdict.config.memory_growth_ratio_max)
        self.assertLessEqual(probe["peak_2n_kib"], self.verdict.config.peak_memory_limit_kib)

    def test_custom_tight_budget_can_reject_everything(self) -> None:
        tight = AdjudicationConfig(baseline_switch_cycles=1, peak_memory_limit_kib=0.01)
        verdict = GradeSwitchAdjudicator(config=tight).evaluate()
        self.assertIsNone(verdict.selected_mode)
        self.assertFalse(verdict.all_constraints_passed)


class TestShadowTrialIsolation(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = GalvanizingCoordinator(":memory:")
        self.intake = StripCoilIntakeService()
        self.frames = self.intake.generate_synthetic_coil_frames(
            num_coils=4, zones_per_coil=5, frames_per_zone=3, include_anomalies=True
        )
        self.wm = max(f.ts_ms for f in self.frames) + 50

    def tearDown(self) -> None:
        self.coord.close()

    def test_shadow_runner_uses_private_state(self) -> None:
        runner = ShadowTrialRunner()
        report = runner.run(self.frames, self.wm, default_candidate_policy(),
                           baseline_policy=default_old_policy())
        self.assertTrue(report.isolated)
        self.assertEqual(report.candidate_policy_version, 2)
        self.assertEqual(report.baseline_policy_version, 1)
        self.assertGreater(report.active_count, 0)
        self.assertTrue(report.shadow_digest)
        comparison = report.comparison["candidate_vs_baseline"]
        self.assertIsNotNone(comparison)
        self.assertEqual(comparison["baseline_policy_version"], 1)
        self.assertIn("zone_mean_deltas", comparison)
        self.assertIn("candidate_param_state", comparison)

    def test_coordinator_shadow_trial_never_changes_live_state(self) -> None:
        before = self.coord._live_fingerprint()
        result = self.coord.run_shadow_trial(default_candidate_policy(), self.frames, self.wm)
        after = self.coord._live_fingerprint()
        self.assertTrue(result["isolated"])
        self.assertTrue(result["live_isolation"]["isolated"])
        self.assertEqual(before, after)
        status = self.coord.get_policy_status()
        self.assertEqual(status["active_policy"]["version"], 1)
        self.assertEqual(status["merged_state"]["total_active_count"], 0)
        self.assertEqual(status["param_state"]["isolation_resets"], 0)
        events = {r.event_type for r in self.coord.store.list_audit_rows(limit=50)}
        self.assertIn("SHADOW_TRIAL", events)
        self.assertIsNotNone(result["audit_row_id"])


class TestRollbackRestoresCoilState(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = GalvanizingCoordinator(":memory:")
        self.intake = StripCoilIntakeService()
        self.frames = self.intake.generate_synthetic_coil_frames(
            num_coils=6, zones_per_coil=6, frames_per_zone=4, include_anomalies=True
        )
        self.wm = max(f.ts_ms for f in self.frames) + 100
        self.buckets = self.intake.partition_by_shard(self.frames, num_shards=4)

    def tearDown(self) -> None:
        self.coord.close()

    def _seed_v1(self) -> tuple[dict[str, object], dict[str, object]]:
        refs = {}
        for idx, bucket in enumerate(self.buckets):
            bid = f"coil-v1-{idx}"
            built = self.coord.build_shard_aggregate(bucket, self.wm, shard_id=f"shard-{idx}")
            refs[bid] = built.shard_agg
            outcome = self.coord.submit_coil_batch(bid, bucket, self.wm, shard_id=f"shard-{idx}")
            self.assertTrue(outcome["applied"])
        status = self.coord.get_policy_status()
        return refs, status

    def test_rollback_rebuilds_unretracted_summaries_without_data_loss(self) -> None:
        refs, before = self._seed_v1()
        expected_digest = before["merged_state"]["digest"]
        expected_count = before["merged_state"]["total_active_count"]
        ref_merge = self.coord._aggregator.merge_batches(
            list(refs.values()), merged_shard_id="active-merged", policy_version=1
        )
        self.assertEqual(self.coord._merged_batch.digest, expected_digest)

        # Incident: strict thin-edge v2 is published and two trial shards stay un-retracted.
        self.coord.publish_policy(default_candidate_policy(), expected_version=1)
        v2_frames = self.intake.generate_synthetic_coil_frames(
            num_coils=2, zones_per_coil=6, frames_per_zone=3, base_ts_ms=1_700_000_200_000
        )
        v2_wm = max(f.ts_ms for f in v2_frames) + 100
        for idx, bucket in enumerate(self.intake.partition_by_shard(v2_frames, num_shards=2)):
            self.coord.submit_coil_batch(f"coil-v2-{idx}", bucket, v2_wm, shard_id=f"v2-{idx}")

        self.assertEqual(self.coord.get_policy_status()["active_policy"]["version"], 2)
        self.assertEqual(len(self.coord.store.list_active_shards(policy_version=2)), 2)

        # Roll back to the old strategy: the previously lost summaries must be restored.
        rb = self.coord.rollback_policy(target_version=1, expected_version=2, reason="incident-revert")
        self.assertEqual(rb["active_policy"]["version"], 1)
        self.assertEqual(rb["state_restore"]["restored_shard_count"], 4)

        restored = self.coord.get_policy_status()
        self.assertEqual(restored["merged_state"]["digest"], expected_digest)
        self.assertEqual(restored["merged_state"]["total_active_count"], expected_count)
        delta = max_batch_delta(self.coord._merged_batch, ref_merge)
        self.assertLessEqual(max(delta), 1e-12)

        # Both v1 and the un-retracted v2 rows remain in the WAL table (history not deleted).
        active_all = self.coord.store.list_active_shards()
        self.assertEqual(len(active_all), 6)
        self.assertEqual(len(self.coord.store.list_active_shards(policy_version=1)), 4)
        self.assertEqual(len(self.coord.store.list_active_shards(policy_version=2)), 2)

    def test_disk_db_reopen_rehydrates_effective_state(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = os.path.join(tmpdir, "switch.db")
            first = GalvanizingCoordinator(db_file)
            try:
                bucket = self.buckets[0]
                first.submit_coil_batch("disk-restore-1", bucket, self.wm, shard_id="shard-0")
                expected = first.get_policy_status()["merged_state"]
                expected_digest = expected["digest"]
                expected_count = expected["total_active_count"]
            finally:
                first.close()

            reopened = GalvanizingCoordinator(db_file)
            try:
                status = reopened.get_policy_status()
                self.assertEqual(status["active_policy"]["version"], 1)
                self.assertEqual(status["merged_state"]["digest"], expected_digest)
                self.assertEqual(status["merged_state"]["total_active_count"], expected_count)
                info = reopened.rebuild_effective_state()
                self.assertEqual(info["restored_shard_count"], 1)
            finally:
                reopened.close()

    def test_out_of_order_continuation_and_retraction_after_restore(self) -> None:
        refs, _ = self._seed_v1()
        self.coord.publish_policy(default_candidate_policy(), expected_version=1)
        self.coord.rollback_policy(target_version=1, expected_version=2)

        # Continue with additional shards submitted in a deliberately shuffled order.
        more_frames = self.intake.generate_synthetic_coil_frames(
            num_coils=3, zones_per_coil=6, frames_per_zone=3, include_anomalies=False,
            base_ts_ms=1_700_000_300_000,
        )
        more_wm = max(f.ts_ms for f in more_frames) + 100
        more_buckets = self.intake.partition_by_shard(more_frames, num_shards=2)
        more_refs = {}
        for idx in (1, 0):  # reverse submission order
            built = self.coord.build_shard_aggregate(more_buckets[idx], more_wm, shard_id=f"new-{idx}")
            more_refs[f"new-{idx}"] = built.shard_agg
            self.coord.submit_coil_batch(f"coil-new-{idx}", more_buckets[idx], more_wm, shard_id=f"new-{idx}")

        all_refs = list(refs.values()) + [more_refs["new-0"], more_refs["new-1"]]
        reference = self.coord._aggregator.merge_batches(
            all_refs, merged_shard_id="reference", policy_version=1
        )
        delta = max_batch_delta(self.coord._merged_batch, reference)
        self.assertEqual(self.coord._merged_batch.total_active_count, reference.total_active_count)
        self.assertLessEqual(max(delta), 1e-12)

        # Retract a WAL-restored shard; result must equal direct reduction of the remainder.
        retract_id = "coil-v1-2"
        result = self.coord.retract_batch(retract_id, reason="late-rework")
        remaining_refs = [
            b for bid, b in zip(
                [f"coil-v1-{i}" for i in range(4)] + ["coil-new-0", "coil-new-1"], all_refs
            ) if bid != retract_id
        ]
        remaining = self.coord._aggregator.merge_batches(
            remaining_refs, merged_shard_id="direct-remaining", policy_version=1
        )
        self.assertTrue(result["retracted"])
        self.assertEqual(result["remaining_active_count"], remaining.total_active_count)
        retract_delta = max_batch_delta(self.coord._merged_batch, remaining)
        self.assertLessEqual(max(retract_delta), 1e-12)


class TestConcurrentSwitchRejection(unittest.TestCase):
    def test_eight_concurrent_publishes_exactly_one_wins(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        barrier = threading.Barrier(8)
        outcomes: list[str] = []
        lock = threading.Lock()

        def worker(index: int) -> None:
            barrier.wait()
            try:
                coord.publish_policy(_light_policy(300 + index, "concurrent"), expected_version=1)
                with lock:
                    outcomes.append("won")
            except OptimisticVersionConflictError:
                with lock:
                    outcomes.append("conflict")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        try:
            self.assertEqual(outcomes.count("won"), 1)
            self.assertEqual(outcomes.count("conflict"), 7)
            self.assertGreaterEqual(coord.store.get_active_policy().version, 300)
        finally:
            coord.close()

    def test_acceptance_race_reports_single_winner(self) -> None:
        race = SwitchAcceptanceReplay._run_concurrent_switch_race()
        self.assertEqual(race["winners"], 1)
        self.assertEqual(race["conflicts"], 7)
        self.assertEqual(race["unexpected"], 0)
        self.assertEqual(race["final_version"], race["winner_version"])


class TestAcceptanceReplayAndArtifacts(unittest.TestCase):
    def test_full_acceptance_report_all_clauses_pass(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        try:
            report = SwitchAcceptanceReplay().run(coord)
            self.assertTrue(report.passed, msg=[c.name for c in report.checks if not c.passed])
            self.assertEqual(len(report.checks), 15)
            for check in report.checks:
                self.assertTrue(check.passed, msg=f"{check.name}: {check.detail}")
            self.assertEqual(report.verdict.selected_mode, "adaptive_gated")
            self.assertIsNotNone(report.shadow_trial)
            payload = report.to_dict()
            self.assertTrue(payload["passed"])
            self.assertIn("checks", payload)
        finally:
            coord.close()

    def test_write_verdict_artifacts(self) -> None:
        verdict = GradeSwitchAdjudicator().evaluate()
        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = os.path.join(tmpdir, "verdict.json")
            md_path = os.path.join(tmpdir, "verdict.md")
            written = write_verdict_artifacts(verdict, json_path=json_path, markdown_path=md_path)
            self.assertEqual(set(written), {"json", "markdown"})
            with open(json_path, encoding="utf-8") as handle:
                parsed = json.load(handle)
            self.assertEqual(parsed["selected_mode"], "adaptive_gated")
            with open(md_path, encoding="utf-8") as handle:
                markdown = handle.read()
            self.assertIn("系统裁决", markdown)
            self.assertIn("adaptive_gated", markdown)


class TestAdjudicationCliAndHttp(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = GalvanizingCoordinator(":memory:")
        self.app = GalvHTTPApplication(self.coord)

    def tearDown(self) -> None:
        self.coord.close()

    def test_cli_adjudicate_writes_artifacts_and_returns_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = os.path.join(tmpdir, "verdict.json")
            md_path = os.path.join(tmpdir, "conclusion.md")
            buf = io.StringIO()
            env_patch = mock.patch.dict(os.environ, {"GALV_DB_PATH": ":memory:"})
            env_patch.start()
            try:
                exit_code = run_cli(
                    ["adjudicate", "--output", json_path, "--conclusion", md_path],
                    stdout_stream=buf,
                )
            finally:
                env_patch.stop()
            self.assertEqual(exit_code, 0)
            payload = json.loads(buf.getvalue())
            self.assertTrue(payload["passed"])
            self.assertEqual(payload["verdict"]["selected_mode"], "adaptive_gated")
            self.assertTrue(os.path.exists(json_path))
            self.assertTrue(os.path.exists(md_path))
            with open(md_path, encoding="utf-8") as handle:
                markdown_text = handle.read()
            self.assertIn("adaptive_gated", markdown_text)
            self.assertEqual(payload["conclusion_artifacts"]["json"], json_path)

    def test_cli_verdict_alias_no_artifacts(self) -> None:
        buf = io.StringIO()
        with mock.patch.dict(os.environ, {"GALV_DB_PATH": ":memory:"}):
            exit_code = run_cli(["verdict", "--no-artifacts"], stdout_stream=buf)
        self.assertEqual(exit_code, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["passed"])
        self.assertNotIn("conclusion_artifacts", payload)

    def test_cli_shadow_trial_command(self) -> None:
        buf = io.StringIO()
        with mock.patch.dict(os.environ, {"GALV_DB_PATH": ":memory:"}):
            exit_code = run_cli(
                ["shadow-trial", "--coils", "2", "--zones", "3", "--frames-per-zone", "2"],
                stdout_stream=buf,
            )
        self.assertEqual(exit_code, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["isolated"])
        self.assertTrue(payload["live_isolation"]["isolated"])

    def test_http_adjudicate_verdict_shadow_acceptance_and_404(self) -> None:
        code, missing = self.app.dispatch("GET", "/api/v1/galvanizing/switch/verdict")
        self.assertEqual(code, 404)
        self.assertEqual(missing["error"], "resource_not_found")

        code, verdict = self.app.dispatch(
            "POST", "/api/v1/galvanizing/switch/adjudicate", b"{}"
        )
        self.assertEqual(code, 200)
        self.assertEqual(verdict["selected_mode"], "adaptive_gated")
        self.assertTrue(verdict["all_constraints_passed"])

        code, latest = self.app.dispatch("GET", "/api/v1/galvanizing/switch/verdict")
        self.assertEqual(code, 200)
        self.assertEqual(latest["selected_mode"], "adaptive_gated")

        body = json.dumps({"coils": 2, "zones": 3, "frames_per_zone": 2}).encode("utf-8")
        code, shadow = self.app.dispatch(
            "POST", "/api/v1/galvanizing/switch/shadow-trial", body
        )
        self.assertEqual(code, 200)
        self.assertTrue(shadow["live_isolation"]["isolated"])

        code, acceptance = self.app.dispatch(
            "POST", "/api/v1/galvanizing/switch/acceptance", b"{}"
        )
        self.assertEqual(code, 200)
        self.assertTrue(acceptance["passed"])
        self.assertTrue(all(c["passed"] for c in acceptance["checks"]))

        # Alias paths are wired as well.
        code, alias_verdict = self.app.dispatch("POST", "/api/v1/galvanizing/adjudicate", b"{}")
        self.assertEqual(code, 200)
        self.assertEqual(alias_verdict["selected_mode"], "adaptive_gated")

    def test_http_adjudicate_rejects_bad_config_as_400(self) -> None:
        body = json.dumps({"config": {"baseline_switch_cycles": "not-an-int"}}).encode("utf-8")
        code, payload = self.app.dispatch(
            "POST", "/api/v1/galvanizing/switch/adjudicate", body
        )
        self.assertEqual(code, 400)
        self.assertEqual(payload["error"], "bad_request")

    def test_routes_listing_includes_new_endpoints(self) -> None:
        code, routes = self.app.dispatch("GET", "/routes")
        self.assertEqual(code, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/v1/galvanizing/switch/shadow-trial", paths)
        self.assertIn("/api/v1/galvanizing/switch/adjudicate", paths)
        self.assertIn("/api/v1/galvanizing/switch/acceptance", paths)
        self.assertIn("/api/v1/galvanizing/switch/verdict", paths)


if __name__ == "__main__":
    unittest.main()

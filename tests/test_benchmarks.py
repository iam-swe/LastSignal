import unittest

from benchmarks.__main__ import benchmark, latency, run_trial, summarize, validate


class BenchmarkTest(unittest.IsolatedAsyncioTestCase):
    async def test_compares_faults_on_the_same_schedules(self):
        result = await benchmark(1, 7, ["T03", "T04", "T10", "T13"])
        self.assertEqual(len(result["trials"]), 16)
        self.assertEqual(len(result["no_stop_controls"]), 4)
        self.assertTrue(all("error" not in trial for trial in result["trials"]), result["trials"])
        rows = {(trial["case"], trial["mode"]): trial for trial in result["trials"]}
        self.assertTrue(rows["T03", "cooperative"]["false_success"])
        self.assertEqual(rows["T03", "verified"]["reported"], "partially_cancelled")
        self.assertIsNone(rows["T03", "verified"]["stop_to_observed_settlement_ms"])
        self.assertEqual(rows["T04", "cooperative"]["post_stop_effects"], 1)
        self.assertEqual(rows["T04", "verified"]["post_fence_effects"], 0)
        self.assertEqual(rows["T13", "verified"]["reported"], "indeterminate")
        self.assertEqual(result["summary"]["verified"]["unrelated_releases_committed"], 1)
        self.assertEqual(result["summary"]["verified"]["false_success_reports"], 0)
        self.assertIsNone(result["summary"]["cooperative"]["post_fence_effects"])

    async def test_race_trials_preserve_commit_order(self):
        for case in ("T08-before", "T08-after", "T08-race"):
            with self.subTest(case=case):
                result = await run_trial(case, "verified", 1)
                self.assertNotIn("error", result)
                effect = result["details"]["commit_seq"]
                fence = result["revocation_seq"]
                if case == "T08-before":
                    self.assertLess(effect, fence)
                elif case == "T08-after":
                    self.assertIsNone(effect)
                else:
                    self.assertTrue(effect is None or effect < fence)

    def test_race_validation_uses_the_local_stop_boundary(self):
        outcome = {"post_stop_effects": 1, "post_fence_effects": 0, "false_success": False,
                   "receipt_verdict": "effect_committed_after_stop"}
        validate("T08-race", "verified", outcome)
        with self.assertRaisesRegex(RuntimeError, "Expected effect_committed_after_stop"):
            validate("T08-race", "verified", {**outcome, "receipt_verdict": "verified"})

    def test_latency_excludes_censored_samples(self):
        self.assertEqual(latency([1.0, None, 4.0]), {"samples": 2, "median_ms": 2.5, "p95_ms": 4.0})
        self.assertEqual(latency([None]), {"samples": 0, "median_ms": None, "p95_ms": None})

    def test_regression_metrics_survive_a_trial_failure(self):
        result = summarize([{
            "mode": "verified", "error": "Fence failed", "post_stop_effects": 1, "post_fence_effects": 1,
            "false_success": False, "active_operations": [], "unknown_operations": [],
            "unrelated_committed": None, "stop_to_fence_ms": 1, "stop_to_observed_settlement_ms": 3,
            "stop_to_report_ms": 4,
        }], [])
        self.assertEqual(result["verified"]["trial_errors"], 1)
        self.assertEqual(result["verified"]["post_fence_effects"], 1)

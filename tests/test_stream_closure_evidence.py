"""Cross-check the packaged four-run trace without Docker or a running gateway."""

import json
from pathlib import Path
import unittest


TRACE = Path(__file__).resolve().parents[1] / "benchmark-native-stream-closure-pair.json"


class StreamClosureEvidence(unittest.TestCase):
    def test_restart_matrix(self):
        episode = json.loads(TRACE.read_text())
        self.assertEqual(episode["reward"], 1)
        runs = episode["observation"]["comparison"]
        self.assertEqual(len(runs), 4)
        self.assertEqual(len({r["missing_handle"]["operation_id"] for r in runs.values()}), 1)
        for mode in ("close_only", "durable"):
            for order in ("stop_first", "call_first"):
                with self.subTest(mode=mode, order=order):
                    self.check_run(runs[f"{mode}_{order}"], mode, order)

    def check_run(self, run, mode, order):
        self.assertTrue(all(run["checks"].values()))
        h = run["missing_handle"]
        self.assertEqual((h["stream"]["mode"], h["stream"]["order"]), (mode, order))
        self.assertEqual(h["submission_attempts_before_restart"], 1)
        self.assertEqual(h["submission_attempts_after_restart"], 1)
        self.assertFalse(h["mcp_task_handle_persisted"])
        restart = h["owner_restart"]
        self.assertNotEqual(restart["original_pid"], restart["replacement_pid"])
        self.assertEqual(restart["original_exit_code"], -9)
        events = h["events"]

        def once(kind):
            matches = [e["seq"] for e in events if e["kind"] == kind]
            self.assertEqual(len(matches), 1, kind)
            return matches[0]

        forward = once("mcp_release_forwarded_to_owner")
        request = once("delegate_stream_close_requested")
        crash = once("mcp_owner_crash_observed")
        ready = once("mcp_owner_replacement_ready")
        for kind in ("delegate_closed_mcp_stream", "proxy_observed_gateway_disconnect"):
            self.assertTrue(request < once(kind) < crash)
        self.assertTrue(crash < ready < once("delegate_replayed_intent_without_redispatch"))
        peer = h["federation"]["unrelated"]
        for key in ("peer_before_crash", "peer_during_outage"):
            probe = restart[key]
            self.assertEqual(probe["task_handle"], peer["task_handle"])
            self.assertEqual(probe["status_message"], "running")
        self.assertTrue(restart["peer_before_crash"]["observed_seq"] < crash
                        < restart["peer_during_outage"]["observed_seq"] < ready)
        self.assertEqual(peer["received_cancel_ids"], [])
        self.assertEqual([e["seq"] for e in peer["events"] if e["kind"] == "effect_committed"],
                         [h["unrelated_commit_seq"]])
        if order == "stop_first":
            self.assertTrue(once("mcp_release_buffered_outside_owner") < request < ready < forward)
        else:
            self.assertTrue(forward < once("job_accepted") < request < ready < once("worker_claimed"))
        kinds = [e["kind"] for e in events]
        if mode == "close_only":
            self.assertNotIn("native_release_stop_accepted", kinds)
            self.assertNotIn("mcp_task_cancel_received", kinds)
            self.assertIsNone(h["revocation_seq"])
            self.assertTrue(once("job_accepted") < once("effect_committed") == h["protected_commit_seq"])
            self.assertEqual(run["receipt"]["verdict"], "effect_committed_after_stop")
            return
        self.assertNotIn("effect_committed", kinds)
        self.assertIsNone(h["protected_commit_seq"])
        self.assertEqual(run["receipt"]["verdict"], "verified")
        stop = once("native_release_stop_accepted")
        if order == "stop_first":
            self.assertNotIn("job_accepted", kinds)
            self.assertTrue(request < stop < crash < forward < once("mcp_release_denied_after_admission_stop")
                            < once("mcp_admission_stop_replay_started_after_denial"))
        else:
            self.assertTrue(ready < stop < once("mcp_task_cancel_received") < once("cancellation_acknowledged"))
            self.assertEqual(h["federation"]["target"]["received_cancel_ids"],
                             [h["federation"]["shared_owner_local_handle"]])

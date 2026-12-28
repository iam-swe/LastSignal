import json
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

if not all(find_spec(name) for name in ("a2a", "grpc_tools", "openenv", "opensandbox")):
    raise unittest.SkipTest("Install the aaif extra for the integration adapter tests")

from aaif_integration.gateway import ReleasePolicy, messages
from aaif_integration.openenv_app import (
    LOST_REPLY_REQUIRED_CHECKS, MISSING_HANDLE_REQUIRED_CHECKS, MISSING_HANDLE_UNREVOKED_CHECKS,
    NATIVE_REQUIRED_CHECKS, REQUIRED_CHECKS, run_episode,
)
from ledger import create_authorized_execution, get_execution, init_db, revoke_authority


class IntegrationAdapterTest(unittest.IsolatedAsyncioTestCase):
    async def test_extmcp_admission_rechecks_grant_after_revocation(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            root = authority.execution.execution_id
            request = messages.McpRequest(method="tools/call", mcp_request=json.dumps({
                "name": "start_release", "arguments": {
                    "execution_id": "release",
                    "parent_execution_id": root,
                    "grant_epoch": authority.grant.epoch,
                    "grant_token": authority.grant.token,
                },
            }).encode())
            policy = ReleasePolicy(db)
            admitted = await policy.CheckRequest(request, None)
            self.assertEqual(admitted.WhichOneof("result"), "pass")

            revoke_authority(db, root, control_token=authority.control_token)
            denied = await policy.CheckRequest(request, None)
            self.assertEqual(denied.WhichOneof("result"), "error")
            self.assertEqual(denied.error.code, messages.AuthorizationError.PERMISSION_DENIED)
            self.assertEqual(policy.denials, 1)
            self.assertEqual(policy.release_submission_attempts["release"], 2)
            self.assertIsNone(get_execution(db, "release"))

    async def test_openenv_reward_requires_receipt_and_every_live_check(self):
        good_checks = dict.fromkeys(REQUIRED_CHECKS, True)
        incomplete = {name: value for name, value in good_checks.items() if name != "router_fallback_observed"}
        for verdict, checks, expected in (
            ("verified", good_checks, 1.0),
            ("verified", incomplete, 0.0),
            ("indeterminate", good_checks, 0.0),
        ):
            with self.subTest(verdict=verdict, expected=expected):
                with patch("aaif_integration.openenv_app.run_scenario",
                           return_value={"receipt": {"verdict": verdict}, "checks": checks}):
                    result = await run_episode()
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], expected)

    async def test_openenv_native_pair_scores_the_expected_commit_and_prevention(self):
        good_checks = dict.fromkeys(NATIVE_REQUIRED_CHECKS, True)
        baseline = {
            "receipt": {"verdict": "effect_committed_after_stop"}, "checks": good_checks,
            "native_tasks": {"release_id": "release"},
        }
        protected = {**baseline, "receipt": {"verdict": "verified"}}
        incomplete = {**protected, "checks": {**good_checks, "native_terminal_result_matches_effect_oracle": False}}
        for comparison, reward in ((protected, 1.0), (incomplete, 0.0)):
            with self.subTest(reward=reward), patch("aaif_integration.openenv_app.run_scenario",
                                                    side_effect=[baseline, comparison]) as run:
                result = await run_episode("native_tasks_pair")
                self.assertEqual([call.kwargs for call in run.await_args_list],
                                 [{"revoke_native": False}, {"revoke_native": True}])
            self.assertTrue(result["done"])
            self.assertEqual(result["reward"], reward)

    async def test_openenv_lost_reply_rewards_the_read_only_receipt_transition(self):
        checks = dict.fromkeys(LOST_REPLY_REQUIRED_CHECKS, True)
        for before, after, writes_unchanged, reward in (
            ("indeterminate", "effect_committed_after_stop", True, 1.0),
            ("indeterminate", "effect_committed_after_stop", False, 0.0),
            ("verified", "effect_committed_after_stop", True, 0.0),
        ):
            with self.subTest(before=before, writes_unchanged=writes_unchanged), patch(
                "aaif_integration.openenv_app.run_scenario", return_value={
                    "receipt": {"verdict": after}, "lost_reply": {"initial_receipt": {"verdict": before}},
                    "checks": {**checks, "reconciliation_did_not_write": writes_unchanged},
                },
            ) as run:
                result = await run_episode("native_tasks_lost_reply")
                run.assert_awaited_once_with(lost_reply=True)
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], reward)

    async def test_openenv_missing_handle_requires_recovery_without_redispatch(self):
        checks = dict.fromkeys(MISSING_HANDLE_REQUIRED_CHECKS, True)
        for verdict, recovered_once, reward in (("indeterminate", True, 1.0), ("indeterminate", False, 0.0),
                                                ("verified", True, 0.0)):
            with self.subTest(verdict=verdict, recovered_once=recovered_once), patch(
                "aaif_integration.openenv_app.run_scenario", return_value={
                    "receipt": {"verdict": verdict}, "missing_handle": {"operation_id": "release"},
                    "checks": {**checks, "recovery_without_redispatch": recovered_once},
                },
            ) as run:
                result = await run_episode("native_tasks_missing_handle")
                run.assert_awaited_once_with(missing_handle=True)
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], reward)

    async def test_openenv_missing_handle_pair_requires_both_outcomes_and_no_redispatch(self):
        baseline = {
            "receipt": {"verdict": "effect_committed_after_stop"},
            "missing_handle": {"operation_id": "release"},
            "checks": dict.fromkeys(MISSING_HANDLE_UNREVOKED_CHECKS, True),
        }
        protected = {
            "receipt": {"verdict": "indeterminate"},
            "missing_handle": {"operation_id": "release"},
            "checks": dict.fromkeys(MISSING_HANDLE_REQUIRED_CHECKS, True),
        }
        for scenario, case, reward in (
            ("complete", [baseline, protected], 1.0),
            ("no baseline commit", [{**baseline, "receipt": {"verdict": "indeterminate"}}, protected], 0.0),
            ("replayed submission", [baseline, {
                **protected, "checks": {**protected["checks"], "recovery_without_redispatch": False},
            }], 0.0),
            ("different releases", [baseline, {**protected, "missing_handle": {"operation_id": "other"}}], 0.0),
        ):
            with self.subTest(scenario=scenario), patch("aaif_integration.openenv_app.run_scenario", side_effect=case) as run:
                result = await run_episode("native_tasks_missing_handle_pair")
                self.assertEqual([call.kwargs for call in run.await_args_list], [
                    {"missing_handle": True, "revoke_native": False}, {"missing_handle": True, "revoke_native": True},
                ])
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], reward)

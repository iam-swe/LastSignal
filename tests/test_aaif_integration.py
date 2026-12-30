import asyncio
import json
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

if not all(find_spec(name) for name in ("a2a", "grpc_tools", "openenv", "opensandbox")):
    raise unittest.SkipTest("Install the aaif extra for the integration adapter tests")

from a2a.server.agent_execution import RequestContext
from a2a.server.events import EventQueue
from a2a.types import Message, MessageSendParams, Part, TextPart
from opensandbox.config import ConnectionConfig

from aaif_integration.gateway import ReleasePolicy, messages
from aaif_integration.openenv_app import (
    BEFORE_SEND_REQUIRED_CHECKS, CANARY_REQUIRED_CHECKS, CONTROLLER_CRASH_REQUIRED_CHECKS, FEDERATED_REQUIRED_CHECKS,
    FENCE_OUTAGE_REQUIRED_CHECKS,
    LOOKUP_DENIED_REQUIRED_CHECKS,
    LOST_REPLY_REQUIRED_CHECKS,
    MISSING_HANDLE_REQUIRED_CHECKS, MISSING_HANDLE_UNREVOKED_CHECKS, NATIVE_REQUIRED_CHECKS, RECOVERED_STOP_REQUIRED_CHECKS,
    REQUIRED_CHECKS, ROLLBACK_REQUIRED_CHECKS, run_episode,
)
from aaif_integration.restart_delegate import RestartableReleaseAgent, read_intent
from ledger import create_authorized_execution, create_execution, get_execution, init_db, revoke_authority


class IntegrationAdapterTest(unittest.IsolatedAsyncioTestCase):
    async def test_overlapping_a2a_message_cannot_change_dispatch_correlation(self):
        def request(message_id):
            incoming = Message(message_id=message_id, role="user", parts=[Part(root=TextPart(text="Test release"))])
            return RequestContext(request=MessageSendParams(message=incoming))

        sandbox_requested, continue_sandbox = asyncio.Event(), asyncio.Event()

        async def create_sandbox(*args, **kwargs):
            sandbox_requested.set()
            await continue_sandbox.wait()
            return SimpleNamespace(
                id="sandbox-test",
                get_info=AsyncMock(return_value=SimpleNamespace(status=SimpleNamespace(state="running"))),
                commands=SimpleNamespace(run=AsyncMock(return_value=SimpleNamespace(
                    error=None, logs=SimpleNamespace(stdout=[SimpleNamespace(text="lastsignal-sandbox-test")]),
                ))),
            )

        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            parent = create_execution(db, kind="test_agent", parent_id=authority.execution.execution_id, grant=authority.grant)
            sandbox = create_execution(db, kind="sandbox", parent_id=parent.execution_id, grant=authority.grant)
            delegate = RestartableReleaseAgent(
                db, parent.execution_id, sandbox.execution_id, ConnectionConfig(domain="127.0.0.1:1"),
                operation_id="release", mcp_url="http://127.0.0.1:1", grant=authority.grant,
            )
            with patch("aaif_integration.delegation.Sandbox.create", side_effect=create_sandbox), patch(
                "aaif_integration.restart_delegate.NativeTaskClient",
            ) as client:
                client.return_value.discover = AsyncMock()
                client.return_value.start = AsyncMock(return_value="task-handle")
                original = asyncio.create_task(delegate.execute(request("first-message"), EventQueue()))
                try:
                    await asyncio.wait_for(sandbox_requested.wait(), 5)
                    with self.assertRaisesRegex(RuntimeError, "already has a delegated A2A task"):
                        await delegate.execute(request("overlapping-message"), EventQueue())
                finally:
                    continue_sandbox.set()
                    delegate.finished.set()
                    await asyncio.wait_for(original, 5)
                self.assertIsNone(delegate.failure)
                self.assertEqual(read_intent(db, "release")["message_id"], "first-message")
                self.assertEqual(read_intent(db, "release")["task_handle"], "task-handle")
                client.return_value.start.assert_awaited_once()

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

    async def test_federated_admission_checks_the_selected_owners_ledger(self):
        with TemporaryDirectory() as directory:
            primary = Path(directory) / "primary.sqlite"
            peer = Path(directory) / "peer.sqlite"
            init_db(primary)
            init_db(peer)
            authority = create_authorized_execution(peer)
            request_args = json.dumps({"name": "start_release", "arguments": {
                "execution_id": "release", "parent_execution_id": authority.execution.execution_id,
                "grant_epoch": authority.grant.epoch, "grant_token": authority.grant.token,
            }}).encode()
            policy = ReleasePolicy(primary, target_databases={"primary": primary, "peer": peer})
            for targets, expected in ((["peer"], "pass"), (["primary"], "error"), ([], "error"),
                                      (["unknown"], "error"), (["primary", "peer"], "error")):
                with self.subTest(targets=targets):
                    request = messages.McpRequest(method="tools/call", mcp_request=request_args, service_names=targets)
                    result = await policy.CheckRequest(request, None)
                    self.assertEqual(result.WhichOneof("result"), expected)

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

    async def test_openenv_before_send_requires_zero_acceptance_and_redispatch(self):
        checks = dict.fromkeys(BEFORE_SEND_REQUIRED_CHECKS, True)
        for failed_check in (None, "target_release_never_accepted_or_committed", "recovery_without_redispatch"):
            with self.subTest(failed_check=failed_check):
                run_checks = {name: name != failed_check for name in checks}
                with patch("aaif_integration.openenv_app.run_scenario", return_value={
                    "receipt": {"verdict": "indeterminate"}, "missing_handle": {"fault_window": "before_send"},
                    "checks": run_checks,
                }) as run:
                    result = await run_episode("native_tasks_before_send_crash")
                    run.assert_awaited_once_with(before_send=True)
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], 1.0 if failed_check is None else 0.0)

    async def test_recovered_stop_requires_runtime_confirmation_beyond_mcp_acknowledgement(self):
        checks = dict.fromkeys(RECOVERED_STOP_REQUIRED_CHECKS, True)
        for verdict, stopped, reward in (("verified", True, 1.0), ("verified", False, 0.0), ("indeterminate", True, 0.0)):
            with self.subTest(verdict=verdict, stopped=stopped), patch(
                "aaif_integration.openenv_app.run_scenario", return_value={
                    "receipt": {"verdict": verdict}, "missing_handle": {},
                    "checks": {**checks, "mcp_runtime_confirmed_cancelled": stopped},
                },
            ) as run:
                result = await run_episode("native_tasks_recover_and_stop")
                run.assert_awaited_once_with(recover_handle=True)
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], reward)

    async def test_denied_lookup_requires_a_proven_write_denial_and_unknown_runtime(self):
        checks = dict.fromkeys(LOOKUP_DENIED_REQUIRED_CHECKS, True)
        for verdict, denied, reward in (("indeterminate", True, 1.0), ("indeterminate", False, 0.0), ("verified", True, 0.0)):
            with self.subTest(verdict=verdict, denied=denied), patch(
                "aaif_integration.openenv_app.run_scenario", return_value={
                    "receipt": {"verdict": verdict}, "missing_handle": {},
                    "checks": {**checks, "running_write_denied_after_failed_lookup": denied},
                },
            ) as run:
                result = await run_episode("native_tasks_recover_stop_lookup_denied")
                run.assert_awaited_once_with(recover_handle=True, lookup_denied=True)
                self.assertTrue(result["done"])
                self.assertEqual(result["reward"], reward)

    async def test_controller_crash_requires_resuming_the_same_stop_and_no_redispatch(self):
        for missing in (None, "same_durable_stop_resumed", "recovery_without_redispatch", "unrelated_release_committed"):
            with self.subTest(missing=missing), patch("aaif_integration.openenv_app.run_scenario", return_value={
                "receipt": {"verdict": "verified"}, "missing_handle": {},
                "checks": {name: name != missing for name in CONTROLLER_CRASH_REQUIRED_CHECKS},
            }) as run:
                result = await run_episode("native_tasks_stop_controller_crash")
                run.assert_awaited_once_with(controller_crash=True)
                self.assertEqual(result["reward"], 1.0 if missing is None else 0.0)

    async def test_federated_reward_requires_correct_cancel_owner_and_peer_commit(self):
        for missing in (None, "colliding_handles_resolved_to_distinct_targets", "only_original_mcp_owner_received_cancel",
                        "unrelated_task_stayed_running_and_committed"):
            with self.subTest(missing=missing), patch("aaif_integration.openenv_app.run_scenario", return_value={
                "receipt": {"verdict": "verified"}, "missing_handle": {},
                "checks": {name: name != missing for name in FEDERATED_REQUIRED_CHECKS},
            }) as run:
                result = await run_episode("native_tasks_federated_stop_controller_crash")
                run.assert_awaited_once_with(federated=True)
                self.assertEqual(result["reward"], 1.0 if missing is None else 0.0)

    async def test_canary_pair_requires_both_orders_pending_and_no_repeat_promotion(self):
        checks = dict.fromkeys(CANARY_REQUIRED_CHECKS, True)
        fenced = {"receipt": {"verdict": "verified"}, "checks": checks,
                  "canary_promotion": {"operation_id": "canary", "order": "fence_first"}}
        promoted = {"receipt": {"verdict": "effect_committed_after_stop"},
                    "canary_promotion": {"operation_id": "canary", "order": "promotion_first"}}
        for missing in (None, "stop_pending_at_destination", "promotion_reconciliation_did_not_write",
                        "canary_outcome_matches_destination_order", "unrelated_release_committed"):
            outcome = {**promoted, "checks": {name: name != missing for name in checks}}
            with self.subTest(missing=missing), patch("aaif_integration.openenv_app.run_scenario", side_effect=[fenced, outcome]) as run:
                result = await run_episode("native_tasks_canary_promotion_pair")
                self.assertEqual([call.kwargs for call in run.await_args_list], [
                    {"canary_order": "fence_first"}, {"canary_order": "promotion_first"},
                ])
                self.assertEqual(result["reward"], 1.0 if missing is None else 0.0)

    async def test_canary_rollback_requires_restoration_without_duplicate_writes(self):
        for missing in (None, "rollback_restored_stable_revision", "rollback_preserved_original_promotion",
                        "rollback_reconciled_without_another_write", "unrelated_release_committed"):
            with self.subTest(missing=missing), patch("aaif_integration.openenv_app.run_scenario", return_value={
                "receipt": {"verdict": "effect_committed_after_stop"}, "missing_handle": {},
                "canary_promotion": {}, "canary_rollback": {},
                "checks": {name: name != missing for name in ROLLBACK_REQUIRED_CHECKS},
            }) as run:
                result = await run_episode("native_tasks_canary_rollback")
                run.assert_awaited_once_with(canary_order="promotion_first", rollback=True)
                self.assertEqual(result["reward"], 1.0 if missing is None else 0.0)

    async def test_canary_outage_reward_requires_independent_cancel_and_fence_recovery(self):
        for missing in (None, "native_cancel_settled_during_fence_outage", "same_stop_fenced_after_outage",
                        "receipt_preserves_unfenced_promotion_uncertainty", "only_original_mcp_owner_received_cancel"):
            with self.subTest(missing=missing), patch("aaif_integration.openenv_app.run_scenario", return_value={
                "receipt": {"verdict": "verified"}, "missing_handle": {}, "canary_promotion": {},
                "checks": {name: name != missing for name in FENCE_OUTAGE_REQUIRED_CHECKS},
            }) as run:
                result = await run_episode("native_tasks_canary_fence_outage")
                run.assert_awaited_once_with(canary_order="fence_first", fence_outage=True)
                self.assertEqual(result["reward"], 1.0 if missing is None else 0.0)

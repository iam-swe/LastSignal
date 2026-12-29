import asyncio
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx

from ledger import (
    cancel_release_job,
    claim_job,
    commit_released_job,
    connect,
    create_authorized_execution,
    create_execution,
    create_job,
    effect_seq,
    get_execution,
    init_db,
    mark_controller_cancelled,
    observations,
    record,
    release_test_gate,
    request_cancellation,
    revoke_authority,
    transition_execution,
)
from verification import EffectEvidence, RuntimeEvidence, observe_a2a_task, observe_local_task, verify_stop


class StopReceiptTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "oracle.sqlite"
        init_db(self.db)

    async def test_release_delivery_waits_for_worker_evidence(self):
        create_job(self.db, "release")
        self.assertEqual(claim_job(self.db), "release")
        self.assertEqual(cancel_release_job(self.db, "release"), "cancel_requested")

        pending = await verify_stop(self.db, "release")
        self.assertEqual(pending.verdict, "cancellation_pending")
        self.assertEqual(pending.quiescence, "active")
        self.assertEqual(pending.operations[0].effect.state, "pending")
        self.assertIsNotNone(pending.operations[0].release_cancel_delivered_seq)
        self.assertIsNone(pending.operations[0].cancellation_acknowledged_seq)

        self.assertTrue(commit_released_job(self.db, "release"))
        verified = await verify_stop(self.db, "release")
        self.assertEqual(verified.verdict, "verified")
        self.assertEqual(verified.quiescence, "verified")
        self.assertEqual(verified.operations[0].runtime.state, "stopped")
        self.assertEqual(verified.operations[0].effect.state, "not_committed")

    async def test_receipt_keeps_pre_stop_and_post_stop_commits_distinct(self):
        controller = create_execution(self.db, kind="controller")
        root_id = controller.execution_id
        create_job(self.db, "before", parent_id=root_id)
        self.assertEqual(claim_job(self.db), "before")
        release_test_gate(self.db, "before")
        self.assertTrue(commit_released_job(self.db, "before"))
        create_job(self.db, "after", parent_id=root_id)
        self.assertEqual(claim_job(self.db), "after")
        transition_execution(self.db, root_id, "cancelled")
        request_cancellation(self.db, root_id)
        release_test_gate(self.db, "after")
        self.assertTrue(commit_released_job(self.db, "after"))
        create_job(self.db, "out_of_scope")

        task = asyncio.create_task(asyncio.sleep(0))
        await task

        async def local(_execution):
            return observe_local_task(task)

        receipt = await verify_stop(self.db, root_id, {"controller": local}, compute_only_ids=[root_id])
        self.assertEqual(receipt.verdict, "effect_committed_after_stop")
        self.assertEqual(receipt.quiescence, "verified")
        operations = {operation.execution_id: operation for operation in receipt.operations}
        self.assertEqual(set(operations), {root_id, "before", "after"})
        self.assertEqual(operations["before"].effect.state, "committed_before_stop")
        self.assertLess(operations["before"].effect.seq, receipt.stop_seq)
        self.assertEqual(operations["after"].effect.state, "committed_after_stop")
        self.assertGreater(operations["after"].effect.seq, receipt.stop_seq)
        self.assertIsNone(operations["after"].effect.after_revocation)

    async def test_branch_uses_ancestor_stop_boundary_and_effect_denial(self):
        authority = create_authorized_execution(self.db)
        root_id = authority.execution.execution_id
        create_job(self.db, "release", parent_id=root_id, grant=authority.grant)
        self.assertEqual(claim_job(self.db), "release")
        revocation = revoke_authority(self.db, root_id, control_token=authority.control_token)
        request_cancellation(self.db, root_id)
        release_test_gate(self.db, "release")
        self.assertTrue(commit_released_job(self.db, "release"))

        receipt = await verify_stop(self.db, "release")
        self.assertEqual(receipt.verdict, "verified")
        self.assertEqual(receipt.root_id, root_id)
        self.assertEqual(receipt.stop_seq, revocation.seq)
        self.assertEqual(receipt.authority_epoch, revocation.epoch)
        self.assertEqual(receipt.controlled_effect_boundary, "fenced")
        self.assertGreater(receipt.cancel_requested_seq, revocation.seq)
        self.assertEqual(len(receipt.operations), 1)
        operation = receipt.operations[0]
        self.assertEqual(operation.runtime.state, "blocked")
        self.assertEqual(operation.effect.state, "prevented")
        self.assertGreater(operation.effect.seq, revocation.seq)
        self.assertIsNone(operation.cancellation_acknowledged_seq)

    async def test_commit_between_local_stop_and_revocation_is_reported(self):
        authority = create_authorized_execution(self.db)
        root_id = authority.execution.execution_id
        create_job(self.db, "release", parent_id=root_id, grant=authority.grant)
        self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")
        mark_controller_cancelled(self.db, root_id)
        local_stop = observations(self.db, root_id)[-1]["seq"]
        self.assertTrue(commit_released_job(self.db, "release"))
        revocation = revoke_authority(self.db, root_id, control_token=authority.control_token)
        request_cancellation(self.db, root_id)

        receipt = await verify_stop(self.db, "release")
        self.assertEqual(receipt.verdict, "effect_committed_after_stop")
        self.assertEqual(receipt.quiescence, "verified")
        self.assertEqual(receipt.local_stop_seq, local_stop)
        self.assertEqual(receipt.stop_seq, revocation.seq)
        self.assertGreater(receipt.cancel_requested_seq, revocation.seq)
        effect = receipt.operations[0].effect
        self.assertEqual(effect.sequence_domain, "controller_ledger")
        self.assertEqual(effect.revocation_seq, revocation.seq)
        self.assertLess(local_stop, effect.seq)
        self.assertLess(effect.seq, revocation.seq)
        self.assertIs(effect.after_local_stop, True)
        self.assertIs(effect.after_revocation, False)

    async def test_fresh_a2a_status_can_verify_stop_without_cancel_ack(self):
        agent = create_execution(self.db, kind="test_agent")
        execution_id = agent.execution_id
        transition_execution(self.db, execution_id, "running")
        request_cancellation(self.db, execution_id)
        calls = []

        def handle(request):
            payload = json.loads(request.content)
            calls.append(payload["method"])
            self.assertEqual(payload["params"], {"id": execution_id})
            return httpx.Response(200, json={
                "jsonrpc": "2.0", "id": payload["id"],
                "result": {"kind": "task", "id": execution_id, "status": {"state": "canceled"}},
            })

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            async def a2a(execution):
                return await observe_a2a_task(client, "http://agent.invalid/a2a", execution.execution_id)

            receipt = await verify_stop(self.db, execution_id, {"test_agent": a2a},
                                        compute_only_ids=[execution_id])
        self.assertEqual(calls, ["tasks/get"])
        self.assertEqual(receipt.verdict, "verified")
        self.assertEqual(receipt.operations[0].runtime.source, "a2a_tasks_get")
        self.assertIsNone(receipt.operations[0].cancellation_acknowledged_seq)
        self.assertEqual(get_execution(self.db, execution_id).state, "running")

    async def test_a2a_missing_or_mismatched_task_stays_indeterminate_despite_registry_ack(self):
        agent = create_execution(self.db, kind="test_agent")
        execution_id = agent.execution_id
        request_cancellation(self.db, execution_id)
        transition_execution(self.db, execution_id, "cancelled")

        for mismatched_id in (False, True):
            with self.subTest(mismatched_id=mismatched_id):
                def handle(request):
                    payload = json.loads(request.content)
                    envelope = {"jsonrpc": "2.0", "id": payload["id"]}
                    if mismatched_id:
                        return httpx.Response(200, json={**envelope, "result": {
                            "kind": "task", "id": "different-task", "status": {"state": "canceled"},
                        }})
                    return httpx.Response(200, json={
                        **envelope, "error": {"code": -32001, "message": "Task not found"},
                    })

                async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
                    async def a2a(execution):
                        return await observe_a2a_task(client, "http://agent.invalid/a2a", execution.execution_id)

                    receipt = await verify_stop(self.db, execution_id, {"test_agent": a2a},
                                                compute_only_ids=[execution_id])
                self.assertEqual(receipt.verdict, "indeterminate")
                self.assertEqual(receipt.operations[0].runtime.state, "unknown")
                self.assertIsNotNone(receipt.operations[0].cancellation_acknowledged_seq)

    async def test_terminal_runtime_without_direct_effect_coverage_is_indeterminate(self):
        external = create_execution(self.db, kind="external_deploy")
        execution_id = external.execution_id
        request_cancellation(self.db, execution_id)

        async def terminal(_execution):
            return RuntimeEvidence("stopped", "external_status")

        receipt = await verify_stop(self.db, execution_id, {"external_deploy": terminal})
        self.assertEqual(receipt.verdict, "indeterminate")
        self.assertEqual(receipt.quiescence, "verified")
        self.assertEqual(receipt.operations[0].effect.state, "unknown")

    async def test_terminal_release_with_pending_destination_effect_is_indeterminate(self):
        create_job(self.db, "release")
        request_cancellation(self.db, "release")
        for state in ("completed", "failed"):
            async def pending_release(_execution):
                return RuntimeEvidence(state, "mcp_tasks_get"), EffectEvidence("pending", "destination")

            with self.subTest(state=state):
                receipt = await verify_stop(self.db, "release", release_probes={"release": pending_release})
                self.assertEqual(receipt.quiescence, "verified")
                self.assertEqual(receipt.operations[0].effect.state, "pending")
                self.assertEqual(receipt.verdict, "indeterminate")

    async def test_probe_timeout_does_not_change_registry_or_verify_stop(self):
        sandbox = create_execution(self.db, kind="sandbox")
        execution_id = sandbox.execution_id
        request_cancellation(self.db, execution_id)
        prior = observations(self.db, execution_id)

        async def stalled(_execution):
            await asyncio.Future()

        receipt = await verify_stop(self.db, execution_id, {"sandbox": stalled},
                                    compute_only_ids=[execution_id], timeout=0.02)
        self.assertEqual(receipt.verdict, "indeterminate")
        self.assertEqual(receipt.operations[0].runtime.reason, "Status probe timed out")
        self.assertEqual(observations(self.db, execution_id), prior)

    async def test_conflicting_release_evidence_does_not_verify_stop(self):
        create_job(self.db, "release")
        self.assertEqual(cancel_release_job(self.db, "release"), "cancelled")
        with closing(connect(self.db)) as conn, conn:
            record(conn, "release", "effect_committed")
        self.assertIsNone(effect_seq(self.db, "release"))

        receipt = await verify_stop(self.db, "release")
        self.assertEqual(receipt.verdict, "indeterminate")
        self.assertEqual(receipt.operations[0].effect.state, "unknown")

    async def test_missing_ledger_does_not_create_a_db_or_produce_a_verified_receipt(self):
        missing = self.db.with_name("missing.sqlite")
        receipt = await verify_stop(missing, "release")
        self.assertEqual(receipt.verdict, "indeterminate")
        self.assertIsNone(receipt.ledger_seq)
        self.assertFalse(missing.exists())

    async def test_terminal_job_without_stop_has_no_cancellation_verdict(self):
        create_job(self.db, "release")
        self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")
        self.assertTrue(commit_released_job(self.db, "release"))

        receipt = await verify_stop(self.db, "release")
        self.assertEqual(receipt.verdict, "not_requested")
        self.assertIsNone(receipt.stop_seq)
        self.assertEqual(receipt.operations[0].effect.state, "committed_unordered")

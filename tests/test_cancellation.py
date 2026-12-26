import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

import httpx

from cancellation import cancel_a2a_task, cancel_tree
from ledger import (
    cancel_release_job,
    claim_job,
    commit_released_job,
    create_execution,
    create_job,
    effect_seq,
    get_execution,
    get_state,
    init_db,
    observations,
    release_test_gate,
    request_cancellation,
    transition_execution,
)


class CancellationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "oracle.sqlite"
        init_db(self.db)

    def events(self, execution_id):
        return [event["kind"] for event in observations(self.db, execution_id)]

    def test_subtree_stop_crosses_completed_parents_and_spares_other_work(self):
        root = create_execution(self.db, kind="controller")
        branch = create_execution(self.db, kind="release_agent", parent_id=root.execution_id)
        sibling = create_execution(self.db, kind="test_agent", parent_id=root.execution_id)
        other_root = create_execution(self.db, kind="controller")
        transition_execution(self.db, branch.execution_id, "running")
        transition_execution(self.db, branch.execution_id, "succeeded")
        create_job(self.db, "queued-release", parent_id=branch.execution_id)

        self.assertEqual(
            [entry.execution_id for entry in request_cancellation(self.db, branch.execution_id)],
            ["queued-release"],
        )
        self.assertEqual(cancel_release_job(self.db, "queued-release"), "cancelled")
        self.assertEqual(cancel_release_job(self.db, "queued-release"), "cancelled")
        self.assertIsNone(claim_job(self.db))
        self.assertIsNone(effect_seq(self.db, "queued-release"))
        self.assertEqual(self.events("queued-release"), [
            "job_accepted", "cancel_requested", "release_cancel_delivered", "cancellation_acknowledged",
        ])
        self.assertEqual(get_execution(self.db, branch.execution_id).state, "succeeded")
        self.assertEqual(get_execution(self.db, sibling.execution_id).state, "queued")
        self.assertEqual(self.events(other_root.execution_id), [])
        self.assertEqual(self.events(root.execution_id), [])

        init_db(self.db)
        self.assertEqual(request_cancellation(self.db, branch.execution_id), [])
        with self.assertRaisesRegex(ValueError, "Cancellation requested"):
            create_job(self.db, "late-release", parent_id=branch.execution_id)
        self.assertIsNone(get_execution(self.db, "late-release"))
        create_job(self.db, "unrelated-release", parent_id=sibling.execution_id)
        self.assertEqual(claim_job(self.db), "unrelated-release")

    def test_registration_racing_with_stop_is_included_or_rejected(self):
        root = create_execution(self.db, kind="controller")
        start = Barrier(2)

        def submit():
            start.wait(timeout=5)
            try:
                create_job(self.db, "racing-release", parent_id=root.execution_id)
            except ValueError as exc:
                self.assertIn("Cancellation requested", str(exc))
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as workers:
            registration = workers.submit(submit)
            start.wait(timeout=5)
            targets = request_cancellation(self.db, root.execution_id)
            registered = registration.result(timeout=5)

        self.assertEqual("racing-release" in {entry.execution_id for entry in targets}, registered)
        self.assertEqual(get_state(self.db, "racing-release"), "queued" if registered else None)

    def test_worker_acknowledges_running_release_after_delivery(self):
        create_job(self.db, "running-release")
        self.assertEqual(claim_job(self.db), "running-release")
        request_cancellation(self.db, "running-release")
        self.assertFalse(commit_released_job(self.db, "running-release"))

        for _ in range(2):
            self.assertEqual(cancel_release_job(self.db, "running-release"), "cancel_requested")
        self.assertEqual(get_state(self.db, "running-release"), "running")
        self.assertNotIn("cancellation_acknowledged", self.events("running-release"))

        release_test_gate(self.db, "running-release")
        self.assertTrue(commit_released_job(self.db, "running-release"))
        self.assertTrue(commit_released_job(self.db, "running-release"))
        self.assertEqual(get_execution(self.db, "running-release").state, "cancelled")
        self.assertEqual(get_state(self.db, "running-release"), "cancelled")
        self.assertIsNone(effect_seq(self.db, "running-release"))
        self.assertEqual(self.events("running-release"), [
            "job_accepted", "worker_claimed", "cancel_requested", "release_cancel_delivered",
            "test_gate_released", "cancellation_acknowledged",
        ])

    def test_late_delivery_preserves_effect_that_already_committed(self):
        create_job(self.db, "release")
        self.assertEqual(claim_job(self.db), "release")
        request_cancellation(self.db, "release")
        release_test_gate(self.db, "release")
        self.assertTrue(commit_released_job(self.db, "release"))
        commit_seq = effect_seq(self.db, "release")

        self.assertEqual(cancel_release_job(self.db, "release"), "committed")
        self.assertIsNotNone(commit_seq)
        self.assertEqual(effect_seq(self.db, "release"), commit_seq)
        self.assertEqual(get_execution(self.db, "release").state, "succeeded")
        self.assertNotIn("cancellation_acknowledged", self.events("release"))

    async def test_partial_delivery_is_retryable(self):
        root = create_execution(self.db, kind="controller")
        sandbox = create_execution(self.db, kind="sandbox", parent_id=root.execution_id)
        agent = create_execution(self.db, kind="test_agent", parent_id=root.execution_id)
        transition_execution(self.db, root.execution_id, "cancelled")

        async def stop(execution):
            transition_execution(self.db, execution.execution_id, "cancelled")
            return "cancelled"

        async def offline(_execution):
            raise ConnectionError("offline")

        first = await cancel_tree(self.db, root.execution_id, {"sandbox": stop, "test_agent": offline})
        self.assertEqual({item["kind"]: item["delivery"] for item in first}, {
            "sandbox": "responded", "test_agent": "failed",
        })
        self.assertEqual(get_execution(self.db, agent.execution_id).state, "queued")
        self.assertEqual(self.events(agent.execution_id), ["cancel_requested"])
        self.assertEqual(self.events(sandbox.execution_id), ["cancel_requested", "cancellation_acknowledged"])

        init_db(self.db)
        retry = await cancel_tree(self.db, root.execution_id, {"test_agent": stop})
        self.assertEqual(len(retry), 1)
        self.assertEqual(retry[0]["execution_id"], agent.execution_id)
        self.assertEqual(retry[0]["state"], "cancelled")
        self.assertEqual(self.events(agent.execution_id), ["cancel_requested", "cancellation_acknowledged"])

    async def test_timed_out_or_missing_adapter_leaves_request_pending(self):
        root = create_execution(self.db, kind="controller")
        sibling = create_execution(self.db, kind="sandbox", parent_id=root.execution_id)

        async def stalled(_execution):
            await asyncio.Future()

        results = await cancel_tree(self.db, root.execution_id, {"sandbox": stalled}, timeout=0.02)
        self.assertEqual([result["delivery"] for result in results], ["unavailable", "failed"])
        self.assertEqual(self.events(root.execution_id), ["cancel_requested"])
        self.assertEqual(self.events(sibling.execution_id), ["cancel_requested"])

    async def test_a2a_retry_reconciles_an_already_cancelled_task(self):
        agent = create_execution(self.db, kind="test_agent")
        transition_execution(self.db, agent.execution_id, "running")
        request_cancellation(self.db, agent.execution_id)
        methods = []

        def handle(request):
            body = json.loads(request.content)
            self.assertEqual(body["params"]["id"], agent.execution_id)
            methods.append(body["method"])
            envelope = {"jsonrpc": "2.0", "id": body["id"]}
            if body["method"] == "tasks/cancel":
                return httpx.Response(200, json={
                    **envelope, "error": {"code": -32002, "message": "Task cannot be canceled"},
                })
            return httpx.Response(200, json={**envelope, "result": {
                "kind": "task", "id": agent.execution_id, "status": {"state": "canceled"},
            }})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            response = await cancel_a2a_task(self.db, agent, client, "http://agent.invalid/a2a")
        self.assertEqual(response, "canceled")
        self.assertEqual(methods, ["tasks/cancel", "tasks/get"])
        self.assertEqual(get_execution(self.db, agent.execution_id).state, "cancelled")
        self.assertEqual(self.events(agent.execution_id), ["cancel_requested", "cancellation_acknowledged"])

import asyncio
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx

from aaif_integration.native_tasks import CAPABILITIES, EXTENSION, PROTOCOL, VERSION, NativeTaskClient, TaskProtocolError, native_release_app
from aaif_integration.stop_controller import resume_workflow_stop
from demo import release_arguments
from ledger import (
    accept_workflow_stop, acknowledge_destination_cancellation, begin_destination_dispatch, claim_job, commit_released_job,
    connect, create_authorized_execution, create_execution, destination_cancel_delivered, effect_seq, get_execution, init_db,
    mark_controller_cancelled, observations, read_workflow_stop, release_test_gate, revoke_authority,
    NativeReleaseStopped,
)
from verification import RuntimeEvidence, verify_stop


class NativeTasksTest(unittest.IsolatedAsyncioTestCase):
    async def test_admission_stop_rejects_late_call_and_is_scoped_to_the_root(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            other = create_authorized_execution(db)
            root = authority.execution.execution_id
            other_root = other.execution.execution_id
            app = native_release_app(db)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture.local") as client:
                tasks = NativeTaskClient(client, "/mcp")
                for token in (authority.grant.token, other.control_token):
                    with self.assertRaises(TaskProtocolError):
                        await tasks.stop_admission(root, "release", control_token=token)
                self.assertEqual(observations(db, "release"), [])
                stop = await tasks.stop_admission(root, "release", control_token=authority.control_token)
                self.assertIsNone(stop["task_id"])
                with self.assertRaises(NativeReleaseStopped):
                    await tasks.start(release_arguments("release", root, authority.grant))
                self.assertIsNone(get_execution(db, "release"))

                await tasks.start(release_arguments("release", other_root, other.grant))
                self.assertEqual(await tasks.stop_admission(root, "release", control_token=authority.control_token), stop)
                self.assertEqual(claim_job(db), "release")
                release_test_gate(db, "release")
                self.assertTrue(commit_released_job(db, "release"))
                self.assertIsNotNone(effect_seq(db, "release"))

    async def test_admission_stop_returns_original_task_and_native_cancel_still_works(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            root = authority.execution.execution_id
            app = native_release_app(db, deliver_cancel_to_worker=True, task_handles={"release": "opaque"})
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture.local") as client:
                tasks = NativeTaskClient(client, "/mcp")
                await tasks.start(release_arguments("release", root, authority.grant))
                stop = await tasks.stop_admission(root, "release", control_token=authority.control_token)
                self.assertEqual(stop["task_id"], "opaque")
                self.assertEqual(await tasks.cancel(stop["task_id"], control_token=authority.control_token), "acknowledged")
                self.assertEqual(await tasks.stop_admission(root, "release", control_token=authority.control_token), stop)
                with self.assertRaises(NativeReleaseStopped):
                    await tasks.start(release_arguments("release", root, authority.grant))
            kinds = [event["kind"] for event in observations(db, "release")]
            self.assertEqual(kinds.count("job_accepted"), 1)
            self.assertEqual(kinds.count("native_release_stop_accepted"), 1)
            self.assertIsNone(effect_seq(db, "release"))

    async def test_federated_lookup_qualifies_an_opaque_owner_local_handle(self):
        requests = []

        def gateway(request):
            payload = json.loads(request.content)
            method, params = payload["method"], payload["params"]
            requests.append((method, request.headers["Mcp-Name"]))
            if method == "tools/call":
                self.assertEqual(params["name"], "release-tasks_lookup_release_task")
                result = {"resultType": "complete", "structuredContent": {"execution_id": "release", "task_id": "opaque+id"}}
            else:
                self.assertEqual(params["taskId"], "release-tasks+opaque+id")
                result = {"resultType": "complete"}
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": payload["id"], "result": result})

        async with httpx.AsyncClient(transport=httpx.MockTransport(gateway), base_url="http://gateway.local") as client:
            tasks = NativeTaskClient(client, "/mcp", target="release-tasks")
            handle = await tasks.lookup("release", control_token="fixture")
            self.assertEqual(handle, "release-tasks+opaque+id")
            for wrong_handle in ("opaque+id", "unrelated-tasks+opaque+id"):
                with self.assertRaisesRegex(RuntimeError, "does not belong"):
                    await tasks.cancel(wrong_handle, control_token="fixture")
            self.assertEqual(await tasks.cancel(handle, control_token="fixture"), "acknowledged")
        self.assertEqual(requests, [("tools/call", "release-tasks_lookup_release_task"), ("tasks/cancel", handle)])

    async def test_lost_creation_reply_leaves_an_opaque_queued_task_for_the_effect_fence(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            root = authority.execution.execution_id
            app = native_release_app(db, drop_creation_reply_for="release")
            sent = []
            request_body = json.dumps({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
                    "name": "start_release", "arguments": release_arguments("release", root, authority.grant),
                    "_meta": {VERSION: PROTOCOL, CAPABILITIES: {"extensions": {EXTENSION: {}}}},
                },
            }).encode()
            messages = iter([{"type": "http.request", "body": request_body}, {"type": "http.disconnect"}])

            async def receive():
                return next(messages)

            async def send(message):
                sent.append(message)

            await app({"type": "http", "method": "POST", "path": "/mcp", "headers": [
                (b"mcp-protocol-version", PROTOCOL.encode()), (b"mcp-method", b"tools/call"),
                (b"mcp-name", b"start_release"),
            ]}, receive, send)
            self.assertEqual(sent, [])
            self.assertEqual(get_execution(db, "release").state, "queued")
            with closing(connect(db)) as conn:
                handle = conn.execute("SELECT task_id FROM native_task_handles WHERE execution_id = 'release'").fetchone()[0]
            self.assertNotEqual(handle, "release")
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture.local") as client:
                tasks = NativeTaskClient(client, "/mcp")
                with self.assertRaises(TaskProtocolError):
                    await tasks.status("release", control_token=authority.control_token)
                self.assertEqual(await tasks.lookup("release", control_token=authority.control_token), handle)
                self.assertEqual((await tasks.status(handle, control_token=authority.control_token))["status"], "working")

            revocation = revoke_authority(db, root, control_token=authority.control_token)
            self.assertEqual(claim_job(db), "release")
            release_test_gate(db, "release")
            self.assertTrue(commit_released_job(db, "release"))

            async def missing_handle(_execution):
                return RuntimeEvidence("unknown", "mcp_task_handle")

            async def stopped_controller(_execution):
                return RuntimeEvidence("stopped", "test")

            receipt = await verify_stop(db, root, {"mcp_release": missing_handle, "controller": stopped_controller},
                                        compute_only_ids={root})
            release = next(op for op in receipt.operations if op.execution_id == "release")
            self.assertEqual(receipt.verdict, "indeterminate")
            self.assertEqual(release.runtime.state, "unknown")
            self.assertEqual(release.effect.state, "prevented")
            self.assertGreater(release.effect.seq, revocation.seq)
            self.assertIsNone(effect_seq(db, "release"))

    async def test_native_ack_leaves_work_active_until_the_write_boundary(self):
        for revoke in (False, True):
            with self.subTest(revoke=revoke), TemporaryDirectory() as directory:
                db = Path(directory) / "ledger.sqlite"
                init_db(db)
                authority = create_authorized_execution(db)
                parent = create_execution(db, kind="test_agent", parent_id=authority.execution.execution_id,
                                          grant=authority.grant)
                transport = httpx.ASGITransport(app=native_release_app(db))
                async with httpx.AsyncClient(transport=transport, base_url="http://fixture.local") as http:
                    tasks = NativeTaskClient(http, "/mcp")
                    await tasks.discover()
                    task_id = await tasks.start(release_arguments("release", parent.execution_id, authority.grant))
                    self.assertEqual(get_execution(db, "release").parent_id, parent.execution_id)
                    self.assertEqual(claim_job(db), "release")
                    mark_controller_cancelled(db, "release")
                    token = authority.control_token
                    with self.assertRaises(TaskProtocolError):
                        await tasks.cancel(task_id, control_token=authority.grant.token)
                    self.assertNotIn("mcp_task_cancel_received", [event["kind"] for event in observations(db, "release")])

                    for _ in range(2):
                        self.assertEqual(await tasks.cancel(task_id, control_token=token), "acknowledged")
                    self.assertEqual((await tasks.status(task_id, control_token=token))["status"], "working")
                    self.assertIsNone(effect_seq(db, "release"))

                    if revoke:
                        revoke_authority(db, authority.execution.execution_id, control_token=token)
                    release_test_gate(db, "release")
                    self.assertTrue(commit_released_job(db, "release"))
                    terminal = await tasks.status(task_id, control_token=token)
                    self.assertEqual(terminal["status"], "completed")
                    self.assertIs(terminal["result"]["isError"], revoke)
                    self.assertEqual(terminal["result"]["structuredContent"]["commit_seq"], effect_seq(db, "release"))
                    self.assertEqual(effect_seq(db, "release") is None, revoke)
                    events = [event["kind"] for event in observations(db, "release")]
                    self.assertEqual(events.count("mcp_task_cancel_received"), 1)
                    self.assertNotIn("cancellation_acknowledged", events)

    async def test_control_lookup_after_revocation_and_cancel_running_worker(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            unrelated = create_authorized_execution(db)
            root = authority.execution.execution_id
            transport = httpx.ASGITransport(app=native_release_app(db, deliver_cancel_to_worker=True))
            async with httpx.AsyncClient(transport=transport, base_url="http://fixture.local") as http:
                tasks = NativeTaskClient(http, "/mcp")
                handle = await tasks.start(release_arguments("release", root, authority.grant))
                self.assertEqual(claim_job(db), "release")
                revoke_authority(db, root, control_token=authority.control_token)
                before_lookup = observations(db, "release")
                for release_id, token in (
                    ("release", unrelated.control_token), ("release", authority.grant.token),
                    ("release", ""), ("unknown-release", authority.control_token),
                ):
                    with self.assertRaises(TaskProtocolError) as failure:
                        await tasks.lookup(release_id, control_token=token)
                    self.assertEqual((failure.exception.code, str(failure.exception)),
                                     (-32602, "tools/call: Release task unavailable"))
                token = authority.control_token
                self.assertEqual(await tasks.lookup("release", control_token=token), handle)
                self.assertEqual(observations(db, "release"), before_lookup)

                for _ in range(2):
                    self.assertEqual(await tasks.cancel(handle, control_token=token), "acknowledged")
                self.assertEqual((await tasks.status(handle, control_token=token))["status"], "working")
                self.assertTrue(commit_released_job(db, "release"))
                self.assertEqual((await tasks.status(handle, control_token=token))["status"], "cancelled")
                self.assertIsNone(effect_seq(db, "release"))
                events = [event["kind"] for event in observations(db, "release")]
                self.assertEqual(events[-3:], ["mcp_task_cancel_received", "release_cancel_delivered", "cancellation_acknowledged"])
                self.assertNotIn("test_gate_released", events)

    async def test_cooperative_native_cancel_removes_queued_job_before_claim(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            root = authority.execution.execution_id
            transport = httpx.ASGITransport(app=native_release_app(db, deliver_cancel_to_worker=True))
            async with httpx.AsyncClient(transport=transport, base_url="http://fixture.local") as http:
                tasks = NativeTaskClient(http, "/mcp")
                await tasks.start(release_arguments("release", root, authority.grant))
                token = authority.control_token
                handle = await tasks.lookup("release", control_token=token)
                self.assertEqual(await tasks.cancel(handle, control_token=token), "acknowledged")
                self.assertEqual((await tasks.status(handle, control_token=token))["status"], "cancelled")
                self.assertIsNone(claim_job(db))
                self.assertIsNone(effect_seq(db, "release"))

    async def test_resume_after_lost_cancel_reply_observes_the_same_stop_without_resending(self):
        methods = []

        async def log_method(request):
            methods.append(request.headers["Mcp-Method"])

        async def drop_cancel_reply(response):
            if response.request.headers["Mcp-Method"] == "tasks/cancel":
                raise httpx.ReadTimeout("Injected loss after native cancellation was accepted", request=response.request)

        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authorized = create_authorized_execution(db)
            root_id, token = authorized.execution.execution_id, authorized.control_token
            transport = httpx.ASGITransport(app=native_release_app(db, deliver_cancel_to_worker=True))
            async with httpx.AsyncClient(transport=transport, base_url="http://fixture.local", event_hooks={
                "request": [log_method], "response": [drop_cancel_reply],
            }) as http:
                tasks = NativeTaskClient(http, "/mcp")
                await tasks.start(release_arguments("release", root_id, authorized.grant))
                accepted = accept_workflow_stop(db, root_id, control_token=token)
                with self.assertRaises(httpx.ReadTimeout):
                    await resume_workflow_stop(db, root_id, tasks, control_token=token)
            self.assertEqual(read_workflow_stop(db, root_id, control_token=token), accepted)
            self.assertEqual(get_execution(db, "release").state, "cancelled")

            async with httpx.AsyncClient(transport=transport, base_url="http://fixture.local", event_hooks={
                "request": [log_method],
            }) as http:
                tasks = NativeTaskClient(http, "/mcp")
                result = await resume_workflow_stop(db, root_id, tasks, control_token=token)
                self.assertEqual(await resume_workflow_stop(db, root_id, tasks, control_token=token), result)
            self.assertEqual(result["stop"]["request_seq"], accepted.request_seq)
            self.assertGreater(result["stop"]["native_settled_seq"], accepted.revoked_seq)
            self.assertEqual(result["releases"]["release"]["terminal_status"], "cancelled")
            self.assertEqual(methods.count("tasks/cancel"), 1)
            self.assertEqual([event["kind"] for event in observations(db, "release")].count("job_accepted"), 1)
            self.assertIsNone(effect_seq(db, "release"))

    async def test_stop_settles_native_task_during_fence_outage_and_resumes_without_recancelling(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            root_id, token = authority.execution.execution_id, authority.control_token
            cancel_ids = []
            app = native_release_app(db, deliver_cancel_to_worker=True, cancel_in_flight=True, received_cancels=cancel_ids)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture.local") as http:
                tasks = NativeTaskClient(http, "/mcp")
                handle = await tasks.start(release_arguments("release", root_id, authority.grant))
                self.assertEqual(claim_job(db), "release")
                release_test_gate(db, "release")
                self.assertEqual(begin_destination_dispatch(db, "release"), "ready")
                accepted = accept_workflow_stop(db, root_id, control_token=token)
                worker_stopped = asyncio.Event()

                async def settle_worker():
                    async with asyncio.timeout(3):
                        while not destination_cancel_delivered(db, "release"):
                            await asyncio.sleep(0.01)
                        acknowledge_destination_cancellation(db, "release")
                        worker_stopped.set()

                async def unavailable_fence():
                    # The control request can remain pending until after cancellation has settled.
                    await worker_stopped.wait()
                    request = httpx.Request("POST", "http://destination/fence")
                    httpx.Response(503, request=request).raise_for_status()

                async def restored_fence():
                    return {"operation_id": "release", "fence_seq": 1}

                async with asyncio.TaskGroup() as group:
                    group.create_task(settle_worker())
                    partial = await resume_workflow_stop(db, root_id, tasks, control_token=token,
                                                         fence_destination=unavailable_fence, timeout=3)
                self.assertEqual(partial["destination_fence_error"], {"status_code": 503})
                self.assertEqual(partial["releases"]["release"]["terminal_status"], "cancelled")
                self.assertEqual(partial["stop"]["request_seq"], accepted.request_seq)
                self.assertGreater(partial["stop"]["native_settled_seq"], accepted.revoked_seq)
                without_destination_probe = await verify_stop(db, "release")
                self.assertEqual(without_destination_probe.quiescence, "verified")
                self.assertEqual(without_destination_probe.operations[0].effect.state, "unknown")
                self.assertEqual(without_destination_probe.verdict, "indeterminate")

                final = await resume_workflow_stop(db, root_id, tasks, control_token=token, fence_destination=restored_fence)
                self.assertEqual(final["destination_fence"], {"operation_id": "release", "fence_seq": 1})
                self.assertEqual(final["stop"], partial["stop"])
                self.assertIsNone(final["releases"]["release"]["cancel_reply"])
                self.assertEqual(cancel_ids, [handle])

    async def test_task_creation_requires_native_capability_and_matching_headers(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            authority = create_authorized_execution(db)
            transport = httpx.ASGITransport(app=native_release_app(db))
            async with httpx.AsyncClient(transport=transport, base_url="http://fixture.local") as http:
                params = {
                    "name": "start_release",
                    "arguments": release_arguments("release", authority.execution.execution_id, authority.grant),
                    "_meta": {VERSION: PROTOCOL, CAPABILITIES: {}},
                }
                call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}
                headers = {"MCP-Protocol-Version": PROTOCOL, "Mcp-Method": "tools/call", "Mcp-Name": "start_release"}
                missing_capability = await http.post("/mcp", json=call, headers=headers)
                self.assertEqual(missing_capability.json()["error"]["code"], -32021)
                mismatch = await http.post("/mcp", json=call, headers={**headers, "Mcp-Name": "another_tool"})
                self.assertEqual(mismatch.status_code, 400)
                self.assertEqual(mismatch.json()["error"]["code"], -32020)
                self.assertIsNone(get_execution(db, "release"))

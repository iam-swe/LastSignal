from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx

from aaif_integration.native_tasks import CAPABILITIES, EXTENSION, PROTOCOL, VERSION, NativeTaskClient, TaskProtocolError, native_release_app
from demo import release_arguments
from ledger import (
    claim_job, commit_released_job, connect, create_authorized_execution, create_execution, effect_seq,
    get_execution, init_db, mark_controller_cancelled, observations, release_test_gate, revoke_authority,
)
from verification import RuntimeEvidence, verify_stop


class NativeTasksTest(unittest.IsolatedAsyncioTestCase):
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

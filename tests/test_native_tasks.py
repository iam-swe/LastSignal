from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx

from aaif_integration.native_tasks import CAPABILITIES, PROTOCOL, VERSION, NativeTaskClient, TaskProtocolError, native_release_app
from demo import release_arguments
from ledger import (
    claim_job, commit_released_job, create_authorized_execution, create_execution, effect_seq,
    get_execution, init_db, mark_controller_cancelled, observations, release_test_gate, revoke_authority,
)


class NativeTasksTest(unittest.IsolatedAsyncioTestCase):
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

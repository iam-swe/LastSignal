from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx

from aaif_integration.destination import destination_app, read_destination_history
from aaif_integration.lost_reply import observe_effect
from ledger import (
    begin_destination_dispatch, claim_job, create_job, effect_seq, get_state, init_db,
    record_destination_reply_lost, release_test_gate, request_cancellation,
)
from verification import RuntimeEvidence, verify_stop


class LostReplyTest(unittest.IsolatedAsyncioTestCase):
    async def test_read_only_reconciliation_of_a_commit_after_reply_loss(self):
        with TemporaryDirectory() as directory:
            destination_db = Path(directory) / "destination.sqlite"
            app = destination_app(destination_db, "release", write_token="write", read_token="read", control_token="control")
            sent = []

            async def disconnect():
                return {"type": "http.disconnect"}

            async def send(message):
                sent.append(message)

            ledger_db = Path(directory) / "ledger.sqlite"
            init_db(ledger_db)
            create_job(ledger_db, "release")
            self.assertEqual(claim_job(ledger_db), "release")
            request_cancellation(ledger_db, "release")
            self.assertEqual(begin_destination_dispatch(ledger_db, "release"), "waiting")
            release_test_gate(ledger_db, "release")
            self.assertEqual(begin_destination_dispatch(ledger_db, "release"), "ready")
            self.assertEqual(begin_destination_dispatch(ledger_db, "release"), "settled")
            await app({"type": "http", "method": "POST", "path": "/operations/release",
                       "headers": [(b"authorization", b"Bearer write")]}, disconnect, send)
            self.assertEqual(sent, [])
            record_destination_reply_lost(ledger_db, "release")
            self.assertEqual(get_state(ledger_db, "release"), "destination_reply_lost")
            self.assertIsNone(effect_seq(ledger_db, "release"))

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://destination") as client:
                control = {"Authorization": "Bearer control"}
                read = {"Authorization": "Bearer read"}
                fence = await client.post("/fence", headers=control)
                self.assertEqual(fence.json()["fence_seq"], 3)
                self.assertEqual((await client.post("/fault/restore-lookup", headers=read)).status_code, 403)

                async def observe_release(execution):
                    effect = await observe_effect(client, "http://destination", execution.execution_id,
                                                  read_token="read", dispatched_after_stop=True)
                    return RuntimeEvidence("unknown", "mcp"), effect

                probes = {"release": observe_release}
                first = await verify_stop(ledger_db, "release", release_probes=probes)
                self.assertEqual(first.verdict, "indeterminate")
                self.assertEqual(first.operations[0].effect.reason, "Destination lookup returned HTTP 503")
                self.assertEqual((await client.post("/fault/restore-lookup", headers=control)).status_code, 204)
                final = await verify_stop(ledger_db, "release", release_probes=probes)
                self.assertEqual(final.verdict, "effect_committed_after_stop")
                self.assertEqual(final.quiescence, "unknown")
                self.assertEqual(final.operations[0].effect.seq, 2)
                self.assertIs(final.operations[0].effect.after_revocation, False)
                self.assertEqual(final.operations[0].effect.revocation_seq, 3)
                self.assertEqual(final.operations[0].effect.sequence_domain, "destination_ledger")
                self.assertIs(final.operations[0].effect.after_local_stop, True)
                self.assertEqual((await client.get("/operations/release", headers=control)).status_code, 403)

            self.assertEqual(read_destination_history(destination_db, "release"), [
                {"seq": 1, "kind": "write_attempted"}, {"seq": 2, "kind": "effect_committed"},
                {"seq": 3, "kind": "authority_revoked"},
            ])

    async def test_destination_enforces_its_own_durable_fence(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "destination.sqlite"
            app = destination_app(db, "release", write_token="write", read_token="read", control_token="control")
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://destination") as client:
                self.assertEqual((await client.post("/fence", headers={"Authorization": "Bearer control"})).status_code, 200)
                response = await client.post("/operations/release", headers={"Authorization": "Bearer write"})
                self.assertEqual(response.status_code, 403)
            self.assertEqual([event["kind"] for event in read_destination_history(db, "release")],
                             ["authority_revoked", "write_attempted", "write_denied"])

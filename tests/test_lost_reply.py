import asyncio
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

import httpx

from aaif_integration.canary import CanaryRace, observe_promotion_effect, revoke_destination, rollback_restored
from aaif_integration.destination import CANARY_REVISION, STABLE_REVISION, canary_rollback_id, destination_app, read_destination_history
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

    async def test_known_destination_commit_with_unknown_stop_order_is_indeterminate(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "ledger.sqlite"
            init_db(db)
            create_job(db, "release")
            request_cancellation(db, "release")

            def status(_request):
                return httpx.Response(200, json={"operation_id": "release", "commit_seq": 8, "fence_seq": 10})

            async with httpx.AsyncClient(transport=httpx.MockTransport(status)) as client:
                async def observe_release(execution):
                    effect = await observe_effect(client, "http://destination", execution.execution_id,
                                                  read_token="read", dispatched_after_stop=False)
                    return RuntimeEvidence("completed", "mcp_tasks_get"), effect

                receipt = await verify_stop(db, "release", release_probes={"release": observe_release})

            effect = receipt.operations[0].effect
            self.assertEqual(receipt.quiescence, "verified")
            self.assertEqual(effect.state, "committed_unordered")
            self.assertEqual(effect.seq, 8)
            self.assertEqual(effect.sequence_domain, "destination_ledger")
            self.assertIsNone(effect.after_local_stop)
            self.assertIs(effect.after_revocation, False)
            self.assertEqual(receipt.verdict, "indeterminate")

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

    async def test_canary_orders_fence_and_promotion_at_the_destination(self):
        for order in ("fence_first", "promotion_first"):
            with self.subTest(order=order), TemporaryDirectory() as directory:
                db = Path(directory) / "destination.sqlite"
                app = destination_app(db, "release", write_token="write", read_token="read", control_token="control", canary=True)
                replies = []

                async def disconnect():
                    return {"type": "http.disconnect"}

                async def send(message):
                    replies.append(message)

                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://destination") as client:
                    race = CanaryRace(client, "http://destination", "release", read_token="read", control_token="control", order=order)
                    async with asyncio.TaskGroup() as tasks:
                        request = tasks.create_task(app({"type": "http", "method": "POST", "path": "/operations/release",
                                                         "headers": [(b"authorization", b"Bearer write")]}, disconnect, send))
                        pending = await race.wait_for("attempt_seq")
                        self.assertEqual(pending["stable_revision"], STABLE_REVISION)
                        self.assertIsNone(pending["fence_seq"])
                        self.assertEqual(observe_promotion_effect(pending).state, "pending")
                        if order == "promotion_first":
                            await race.open_promotion_gate()
                            await request
                            promoted = await race.status()
                            effect = observe_promotion_effect(promoted)
                            self.assertEqual(effect.state, "committed_after_stop")
                            self.assertIsNone(effect.after_revocation)
                        fence = await revoke_destination(client, race.url, "release", control_token="control")
                        if order == "fence_first":
                            await race.open_promotion_gate()
                            await request
                    before_lookup = read_destination_history(db, "release")
                    final = await race.status()
                    self.assertEqual(final["fence_seq"], fence["fence_seq"])
                    self.assertEqual(read_destination_history(db, "release"), before_lookup)
                    self.assertEqual([e["kind"] for e in before_lookup].count("write_attempted"), 1)
                    if order == "fence_first":
                        self.assertEqual(replies[0]["status"], 403)
                        self.assertEqual(final["stable_revision"], STABLE_REVISION)
                        self.assertEqual(observe_promotion_effect(final).state, "prevented")
                        self.assertLess(final["fence_seq"], final["denial_seq"])
                        self.assertIsNone(final["commit_seq"])
                    else:
                        self.assertEqual(replies, [])
                        self.assertEqual(final["stable_revision"], CANARY_REVISION)
                        self.assertIs(observe_promotion_effect(final).after_revocation, False)
                        self.assertLess(final["commit_seq"], final["fence_seq"])

    async def test_canary_rollback_is_fenced_scoped_and_idempotent_after_restart(self):
        with TemporaryDirectory() as directory:
            db = Path(directory) / "destination.sqlite"
            options = {"write_token": "write", "read_token": "read", "control_token": "control",
                       "canary": True, "rollback_token": "rollback"}
            app = destination_app(db, "release", **options)
            transport = httpx.ASGITransport(app=app)
            route = "/operations/release/rollback"

            async def disconnect():
                return {"type": "http.disconnect"}

            async def fail_if_replied(_message):
                self.fail("The promotion reply should be lost")

            async with httpx.AsyncClient(transport=transport, base_url="http://destination") as client:
                race = CanaryRace(client, "http://destination", "release", read_token="read", control_token="control",
                                  order="promotion_first")
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(app({"type": "http", "method": "POST", "path": "/operations/release",
                                           "headers": [(b"authorization", b"Bearer write")]}, disconnect, fail_if_replied))
                    await race.wait_for("attempt_seq")
                    await race.open_promotion_gate()
                promoted = await race.status()
                promotion_seq = promoted["commit_seq"]
                rollback_id = canary_rollback_id("release", promotion_seq)
                args = {"promotion_seq": promotion_seq, "rollback_id": rollback_id}
                credential = {"Authorization": "Bearer rollback"}
                for token in ("read", "write", "control"):
                    response = await client.post(route, headers={"Authorization": f"Bearer {token}"}, json=args)
                    self.assertEqual(response.status_code, 403)
                self.assertEqual((await client.post(route, headers=credential, json=args)).status_code, 409)
                fence = await revoke_destination(client, race.url, "release", control_token="control")
                # Simulate a later writer of the same revision. Its generation makes this rollback stale.
                with sqlite3.connect(db) as conn:
                    conn.execute("UPDATE stable_releases SET change_seq = ?", (fence["fence_seq"],))
                self.assertEqual((await client.post(route, headers=credential, json=args)).status_code, 409)
                self.assertEqual((await race.status())["stable_revision"], CANARY_REVISION)
                with sqlite3.connect(db) as conn:
                    conn.execute("UPDATE stable_releases SET change_seq = ?", (promotion_seq,))

                with self.assertRaises(TimeoutError):
                    async with asyncio.timeout(0.2):
                        await client.post(route, headers=credential, json=args)
                restored = await race.status()
                self.assertTrue(rollback_restored(restored))
                self.assertEqual(observe_promotion_effect(restored).state, "committed_after_stop")

            restarted = destination_app(db, "release", **options)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=restarted), base_url="http://destination") as client:
                reply = await client.post(route, headers=credential, json=args)
                self.assertEqual(reply.json(), restored["rollback"])
                other_seq = promotion_seq + 1
                conflicting = {"promotion_seq": other_seq, "rollback_id": canary_rollback_id("release", other_seq)}
                self.assertEqual((await client.post(route, headers=credential, json=conflicting)).status_code, 409)
            kinds = [event["kind"] for event in read_destination_history(db, "release")]
            self.assertEqual(kinds.count("rollback_committed"), 1)
            self.assertEqual(kinds.count("effect_committed"), 1)
            self.assertEqual(kinds.count("write_attempted"), 1)

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from ledger import (
    AuthorityDenied,
    ExecutionGrant,
    accept_workflow_stop,
    cancel_release_job,
    check_release_grant,
    claim_job,
    commit_released_job,
    connect,
    create_authorized_execution,
    create_execution,
    create_job,
    effect_seq,
    get_execution,
    get_release_job_status,
    get_state,
    init_db,
    observations,
    read_workflow_stop,
    release_test_gate,
    revoke_authority,
)


class ExecutionAuthorityTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "oracle.sqlite"
        init_db(self.db)

    def test_release_and_delegation_require_a_grant_bound_to_the_root(self):
        authorized = create_authorized_execution(self.db)
        other = create_authorized_execution(self.db)
        root_id = authorized.execution.execution_id
        delegate = create_execution(self.db, kind="release_agent", parent_id=root_id, grant=authorized.grant)

        invalid_grants = (
            None,
            other.grant,
            ExecutionGrant(authorized.grant.epoch + 1, authorized.grant.token),
            ExecutionGrant(authorized.grant.epoch, authorized.control_token),
        )
        for grant in invalid_grants:
            with self.subTest(grant=grant):
                with self.assertRaises(AuthorityDenied):
                    create_job(self.db, "denied", parent_id=delegate.execution_id, grant=grant)
                with self.assertRaises(AuthorityDenied):
                    create_execution(self.db, kind="sandbox", parent_id=delegate.execution_id, grant=grant)
        with self.assertRaises(AuthorityDenied):
            create_job(self.db, "denied", grant=authorized.grant)
        self.assertIsNone(get_execution(self.db, "denied"))
        self.assertEqual(observations(self.db, "denied"), [])

        create_job(self.db, "allowed", parent_id=delegate.execution_id, grant=authorized.grant)
        self.assertEqual(get_execution(self.db, "allowed").root_id, root_id)

    def test_revocation_persists_and_blocks_the_effect_without_cancel_delivery(self):
        authorized = create_authorized_execution(self.db)
        root_id = authorized.execution.execution_id
        create_job(self.db, "release", parent_id=root_id, grant=authorized.grant)
        self.assertEqual(claim_job(self.db), "release")

        revocation = revoke_authority(self.db, root_id, control_token=authorized.control_token)
        init_db(self.db)
        self.assertEqual(revoke_authority(self.db, root_id, control_token=authorized.control_token), revocation)
        self.assertEqual(revocation.epoch, authorized.grant.epoch + 1)
        self.assertEqual(observations(self.db, root_id), [
            {"seq": revocation.seq, "kind": "authority_revoked"},
        ])
        for grant in (authorized.grant, ExecutionGrant(revocation.epoch, authorized.grant.token)):
            with self.assertRaises(AuthorityDenied):
                create_job(self.db, "stale", parent_id=root_id, grant=grant)

        self.assertEqual(get_state(self.db, "release"), "running")
        release_test_gate(self.db, "release")
        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertIsNone(effect_seq(self.db, "release"))
        self.assertEqual(get_state(self.db, "release"), "authority_denied")
        self.assertEqual(get_execution(self.db, "release").state, "failed")
        events = observations(self.db, "release")
        self.assertEqual([event["kind"] for event in events], [
            "job_accepted", "worker_claimed", "test_gate_released", "effect_denied",
        ])
        self.assertGreater(events[-1]["seq"], revocation.seq)

    def test_workflow_stop_acceptance_rolls_back_intent_and_revocation_together(self):
        authorized = create_authorized_execution(self.db)
        root_id, token = authorized.execution.execution_id, authorized.control_token
        with closing(connect(self.db)) as conn, conn:
            conn.execute("""CREATE TRIGGER abort_workflow_stop BEFORE INSERT ON workflow_stops
                            BEGIN SELECT RAISE(ABORT, 'injected Stop acceptance failure'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "injected Stop acceptance failure"):
            accept_workflow_stop(self.db, root_id, control_token=token)
        check_release_grant(self.db, root_id, authorized.grant)
        self.assertIsNone(read_workflow_stop(self.db, root_id, control_token=token))
        self.assertEqual(observations(self.db, root_id), [])

        with closing(connect(self.db)) as conn, conn:
            conn.execute("DROP TRIGGER abort_workflow_stop")
        with self.assertRaises(AuthorityDenied):
            accept_workflow_stop(self.db, root_id, control_token=authorized.grant.token)
        accepted = accept_workflow_stop(self.db, root_id, control_token=token)
        self.assertEqual(accept_workflow_stop(self.db, root_id, control_token=token), accepted)
        self.assertEqual(read_workflow_stop(self.db, root_id, control_token=token), accepted)
        self.assertIsNone(accepted.native_settled_seq)
        self.assertEqual(observations(self.db, root_id), [
            {"seq": accepted.request_seq, "kind": "cancel_requested"},
            {"seq": accepted.revoked_seq, "kind": "authority_revoked"},
        ])
        with self.assertRaises(AuthorityDenied):
            check_release_grant(self.db, root_id, authorized.grant)

    def test_control_authority_survives_revocation_and_is_root_scoped(self):
        authorized = create_authorized_execution(self.db)
        other = create_authorized_execution(self.db)
        root_id = authorized.execution.execution_id
        create_job(self.db, "release", parent_id=root_id, grant=authorized.grant)

        for token in (None, authorized.grant.token, other.control_token):
            with self.subTest(token_provided=token is not None):
                with self.assertRaises(AuthorityDenied):
                    revoke_authority(self.db, root_id, control_token=token)
                with self.assertRaises(AuthorityDenied):
                    get_release_job_status(self.db, "release", control_token=token)
                with self.assertRaises(AuthorityDenied):
                    cancel_release_job(self.db, "release", control_token=token)
        self.assertEqual(get_state(self.db, "release"), "queued")

        revoke_authority(self.db, root_id, control_token=authorized.control_token)
        self.assertEqual(
            get_release_job_status(self.db, "release", control_token=authorized.control_token), "queued"
        )
        self.assertEqual(
            cancel_release_job(self.db, "release", control_token=authorized.control_token), "cancelled"
        )
        self.assertEqual(get_execution(self.db, "release").state, "cancelled")

    def test_expiry_is_checked_at_admission_and_at_the_effect(self):
        with patch("ledger.time", return_value=1000):
            authorized = create_authorized_execution(self.db, ttl_seconds=10)
            root_id = authorized.execution.execution_id
            create_job(self.db, "release", parent_id=root_id, grant=authorized.grant)
            self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")
        with patch("ledger.time", return_value=1010):
            with self.assertRaises(AuthorityDenied):
                create_job(self.db, "expired", parent_id=root_id, grant=authorized.grant)
            self.assertTrue(commit_released_job(self.db, "release"))
        self.assertEqual(get_state(self.db, "release"), "authority_denied")
        self.assertIsNone(effect_seq(self.db, "release"))

    def test_missing_admitted_epoch_denies_a_protected_effect(self):
        authorized = create_authorized_execution(self.db)
        create_job(self.db, "release", parent_id=authorized.execution.execution_id, grant=authorized.grant)
        self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")
        with closing(connect(self.db)) as conn, conn:
            conn.execute("DELETE FROM release_grants WHERE execution_id = 'release'")

        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertEqual(get_state(self.db, "release"), "authority_denied")
        self.assertIsNone(effect_seq(self.db, "release"))

    def test_unavailable_authority_data_fails_closed(self):
        authorized = create_authorized_execution(self.db)
        create_job(self.db, "release", parent_id=authorized.execution.execution_id, grant=authorized.grant)
        self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")

        def restricted_connection(db):
            def authorize(action, table, *_):
                if action == sqlite3.SQLITE_READ and table == "execution_authorities":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            conn = connect(db)
            conn.set_authorizer(authorize)
            return conn

        with patch("ledger.connect", side_effect=restricted_connection):
            with self.assertRaises(sqlite3.DatabaseError):
                commit_released_job(self.db, "release")
        self.assertEqual(get_state(self.db, "release"), "running")
        self.assertIsNone(effect_seq(self.db, "release"))
        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertIsNotNone(effect_seq(self.db, "release"))

    def test_commit_before_revocation_survives_and_other_root_can_still_commit(self):
        authorized = create_authorized_execution(self.db)
        other = create_authorized_execution(self.db)
        root_id = authorized.execution.execution_id
        create_job(self.db, "release", parent_id=root_id, grant=authorized.grant)
        self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")
        self.assertTrue(commit_released_job(self.db, "release"))
        commit = effect_seq(self.db, "release")

        revocation = revoke_authority(self.db, root_id, control_token=authorized.control_token)
        self.assertIsNotNone(commit)
        self.assertLess(commit, revocation.seq)
        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertEqual(effect_seq(self.db, "release"), commit)
        self.assertEqual(get_state(self.db, "release"), "committed")

        create_job(self.db, "other", parent_id=other.execution.execution_id, grant=other.grant)
        self.assertEqual(claim_job(self.db), "other")
        release_test_gate(self.db, "other")
        self.assertTrue(commit_released_job(self.db, "other"))
        self.assertGreater(effect_seq(self.db, "other"), revocation.seq)

    def test_concurrent_commit_and_revocation_follow_commit_order(self):
        authorized = create_authorized_execution(self.db)
        root_id = authorized.execution.execution_id
        create_job(self.db, "release", parent_id=root_id, grant=authorized.grant)
        self.assertEqual(claim_job(self.db), "release")
        release_test_gate(self.db, "release")
        start = Barrier(2)

        def commit():
            start.wait(timeout=5)
            return commit_released_job(self.db, "release")

        with ThreadPoolExecutor(max_workers=2) as processes:
            result = processes.submit(commit)
            start.wait(timeout=5)
            revocation = revoke_authority(self.db, root_id, control_token=authorized.control_token)
            self.assertTrue(result.result(timeout=5))

        commit_seq = effect_seq(self.db, "release")
        if commit_seq is not None:
            self.assertLess(commit_seq, revocation.seq)
            self.assertEqual(get_state(self.db, "release"), "committed")
        else:
            denial = observations(self.db, "release")[-1]
            self.assertEqual(denial["kind"], "effect_denied")
            self.assertGreater(denial["seq"], revocation.seq)

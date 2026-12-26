from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from ledger import (
    claim_job,
    commit_released_job,
    create_execution,
    create_job,
    descendants,
    effect_seq,
    get_execution,
    get_state,
    init_db,
    observations,
    release_test_gate,
    transition_execution,
)


class ExecutionRegistryTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "oracle.sqlite"
        init_db(self.db)

    def test_discover_nested_executions_after_controller_stops(self):
        root = create_execution(self.db, kind="controller")
        test_agent = create_execution(self.db, kind="test_agent", parent_id=root.execution_id)
        release_agent = create_execution(self.db, kind="release_agent", parent_id=root.execution_id)
        sandbox = create_execution(self.db, kind="sandbox", parent_id=test_agent.execution_id)
        other_root = create_execution(self.db, kind="controller")
        create_execution(self.db, kind="test_agent", parent_id=other_root.execution_id)
        create_job(self.db, "release", parent_id=release_agent.execution_id)

        transition_execution(self.db, root.execution_id, "running")
        self.assertEqual(claim_job(self.db), "release")
        transition_execution(self.db, root.execution_id, "cancelled")
        self.assertFalse(commit_released_job(self.db, "release"))
        self.assertIsNone(effect_seq(self.db, "release"))

        init_db(self.db)
        tree = descendants(self.db, root.execution_id)
        self.assertEqual(
            {entry.execution_id for entry in tree},
            {test_agent.execution_id, release_agent.execution_id, sandbox.execution_id, "release"},
        )
        self.assertTrue(all(entry.root_id == root.execution_id for entry in tree))
        self.assertEqual({entry.parent_id for entry in tree[:2]}, {root.execution_id})
        self.assertEqual(descendants(self.db, test_agent.execution_id), [sandbox])
        job = get_execution(self.db, "release")
        self.assertEqual(descendants(self.db, release_agent.execution_id), [job])
        self.assertEqual(job.state, "running")

        release_test_gate(self.db, "release")
        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertTrue(commit_released_job(self.db, "release"))
        self.assertEqual(get_execution(self.db, "release").state, "succeeded")
        self.assertEqual(get_state(self.db, "release"), "committed")
        self.assertEqual(get_execution(self.db, root.execution_id).state, "cancelled")
        self.assertEqual(
            [event["kind"] for event in observations(self.db, "release")],
            ["job_accepted", "worker_claimed", "test_gate_released", "effect_committed"],
        )

    def test_reject_invalid_registration_and_transitions(self):
        with self.assertRaisesRegex(ValueError, "Unknown parent"):
            create_job(self.db, "orphan", parent_id="missing")
        self.assertIsNone(get_execution(self.db, "orphan"))
        self.assertIsNone(get_state(self.db, "orphan"))
        self.assertEqual(observations(self.db, "orphan"), [])

        root = create_execution(self.db, kind="controller")
        with self.assertRaisesRegex(ValueError, "Invalid execution transition"):
            transition_execution(self.db, root.execution_id, "succeeded")
        self.assertEqual(get_execution(self.db, root.execution_id).state, "queued")
        transition_execution(self.db, root.execution_id, "cancelled")
        with self.assertRaisesRegex(ValueError, "Invalid execution transition"):
            transition_execution(self.db, root.execution_id, "running")

        create_job(self.db, "standalone")
        with self.assertRaisesRegex(ValueError, "managed by the worker"):
            transition_execution(self.db, "standalone", "cancelled")
        self.assertEqual(get_execution(self.db, "standalone").state, "queued")
        self.assertEqual(get_state(self.db, "standalone"), "queued")

    def test_open_phase_one_database(self):
        legacy = self.db.with_name("phase-one.sqlite")
        with closing(sqlite3.connect(legacy)) as conn, conn:
            conn.executescript("""
                CREATE TABLE jobs (
                    execution_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    gate_open INTEGER NOT NULL DEFAULT 0
                );
                INSERT INTO jobs (execution_id, state, gate_open)
                VALUES ('old-release', 'committed', 1), ('pending-release', 'queued', 0);
                """)
        init_db(legacy)
        init_db(legacy)

        execution = get_execution(legacy, "old-release")
        self.assertIsNone(execution.parent_id)
        self.assertEqual(execution.root_id, "old-release")
        self.assertEqual(execution.state, "succeeded")
        self.assertEqual(get_state(legacy, "old-release"), "committed")
        self.assertEqual(claim_job(legacy), "pending-release")
        self.assertEqual(get_execution(legacy, "pending-release").state, "running")

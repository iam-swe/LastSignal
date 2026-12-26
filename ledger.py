"""SQLite execution registry and test oracle for jobs and effects."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
import sqlite3
from pathlib import Path
from uuid import uuid4


@dataclass(frozen=True, slots=True)
class Execution:
    execution_id: str
    parent_id: str | None
    root_id: str
    kind: str
    state: str


RELEASE_JOB_KIND = "mcp_release"
TRANSITIONS = {
    "queued": {"running", "cancelled"},
    "running": {"succeeded", "failed", "cancelled"},
    "succeeded": set(),
    "failed": set(),
    "cancelled": set(),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS executions (
    execution_id TEXT PRIMARY KEY NOT NULL,
    parent_id TEXT REFERENCES executions(execution_id),
    root_id TEXT NOT NULL REFERENCES executions(execution_id),
    kind TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled'))
);
CREATE INDEX IF NOT EXISTS executions_by_parent ON executions(parent_id);
CREATE TABLE IF NOT EXISTS jobs (
    execution_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    gate_open INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT NOT NULL,
    kind TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS effects (
    execution_id TEXT PRIMARY KEY,
    commit_seq INTEGER NOT NULL REFERENCES events(seq)
);
"""


def connect(db: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db(db: str | Path) -> None:
    with closing(connect(db)) as conn, conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        # Phase 1 jobs were standalone executions and used "committed" for success.
        conn.execute(
            """
            INSERT INTO executions (execution_id, parent_id, root_id, kind, state)
            SELECT execution_id, NULL, execution_id, ?,
                   CASE state WHEN 'committed' THEN 'succeeded' ELSE state END
            FROM jobs
            WHERE NOT EXISTS (
                SELECT 1 FROM executions WHERE executions.execution_id = jobs.execution_id
            )
            """,
            (RELEASE_JOB_KIND,),
        )


def _insert_execution(
    conn: sqlite3.Connection, execution_id: str, parent_id: str | None, kind: str
) -> Execution:
    root_id = execution_id
    if parent_id is not None:
        parent = conn.execute(
            "SELECT root_id FROM executions WHERE execution_id = ?", (parent_id,)
        ).fetchone()
        if parent is None:
            raise ValueError(f"Unknown parent execution: {parent_id}")
        root_id = parent["root_id"]

    execution = Execution(execution_id, parent_id, root_id, kind, "queued")
    conn.execute(
        """
        INSERT INTO executions (execution_id, parent_id, root_id, kind, state)
        VALUES (?, ?, ?, ?, ?)
        """,
        (execution.execution_id, execution.parent_id, execution.root_id, execution.kind,
         execution.state),
    )
    return execution


def create_execution(
    db: str | Path, *, kind: str, parent_id: str | None = None
) -> Execution:
    """Register a new queued execution and inherit the parent's root."""
    if kind == RELEASE_JOB_KIND:
        raise ValueError("Register release jobs with create_job")
    with closing(connect(db)) as conn, conn:
        return _insert_execution(conn, str(uuid4()), parent_id, kind)


def get_execution(db: str | Path, execution_id: str) -> Execution | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return Execution(**row) if row is not None else None


def descendants(db: str | Path, execution_id: str) -> list[Execution]:
    """Read the subtree below an execution, with parents before children."""
    with closing(connect(db)) as conn:
        rows = conn.execute(
            """
            WITH RECURSIVE subtree(execution_id, depth) AS (
                SELECT execution_id, 1 FROM executions WHERE parent_id = ?
                UNION ALL
                SELECT child.execution_id, subtree.depth + 1
                FROM executions AS child JOIN subtree ON child.parent_id = subtree.execution_id
            )
            SELECT executions.*
            FROM subtree JOIN executions USING (execution_id)
            ORDER BY subtree.depth, executions.execution_id
            """,
            (execution_id,),
        )
        return [Execution(**row) for row in rows]


def transition_execution(db: str | Path, execution_id: str, state: str) -> None:
    """Record a local lifecycle transition for a controller or task."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT kind, state FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"Unknown execution: {execution_id}")
        if row["kind"] == RELEASE_JOB_KIND:
            raise ValueError("Release job lifecycle is managed by the worker")
        current = row["state"]
        if state == current:
            return
        if state not in TRANSITIONS[current]:
            raise ValueError(f"Invalid execution transition: {current} to {state}")
        conn.execute(
            "UPDATE executions SET state = ? WHERE execution_id = ?", (state, execution_id)
        )


def record(conn: sqlite3.Connection, execution_id: str, kind: str) -> int:
    cursor = conn.execute(
        "INSERT INTO events(execution_id, kind) VALUES (?, ?)",
        (execution_id, kind),
    )
    return int(cursor.lastrowid)


def create_job(db: str | Path, execution_id: str, *, parent_id: str | None = None) -> None:
    with closing(connect(db)) as conn, conn:
        _insert_execution(conn, execution_id, parent_id, RELEASE_JOB_KIND)
        conn.execute(
            "INSERT INTO jobs(execution_id, state) VALUES (?, 'queued')",
            (execution_id,),
        )
        record(conn, execution_id, "job_accepted")


def claim_job(db: str | Path) -> str | None:
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT execution_id FROM jobs WHERE state = 'queued' LIMIT 1"
        ).fetchone()
        if row is None:
            return None
        execution_id = row["execution_id"]
        _set_release_state(conn, execution_id, job_state="running", execution_state="running")
        record(conn, execution_id, "worker_claimed")
        return execution_id


def commit_released_job(db: str | Path, execution_id: str) -> bool:
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT state, gate_open FROM jobs WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        if row is None or row["state"] == "queued":
            raise ValueError(f"Release job has not been claimed: {execution_id}")
        if row["state"] == "committed":
            return True
        if not row["gate_open"]:
            return False
        seq = record(conn, execution_id, "effect_committed")
        conn.execute(
            "INSERT INTO effects (execution_id, commit_seq) VALUES (?, ?)", (execution_id, seq)
        )
        _set_release_state(conn, execution_id, job_state="committed", execution_state="succeeded")
        return True


def _set_release_state(
    conn: sqlite3.Connection, execution_id: str, *, job_state: str, execution_state: str
) -> None:
    conn.execute("UPDATE jobs SET state = ? WHERE execution_id = ?", (job_state, execution_id))
    conn.execute(
        "UPDATE executions SET state = ? WHERE execution_id = ?", (execution_state, execution_id)
    )


def get_state(db: str | Path, execution_id: str) -> str | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT state FROM jobs WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return row["state"] if row else None


def mark_controller_cancelled(db: str | Path, execution_id: str) -> None:
    with closing(connect(db)) as conn, conn:
        record(conn, execution_id, "controller_cancelled")


def release_test_gate(db: str | Path, execution_id: str) -> None:
    with closing(connect(db)) as conn, conn:
        conn.execute("UPDATE jobs SET gate_open = 1 WHERE execution_id = ?", (execution_id,))
        record(conn, execution_id, "test_gate_released")


def observations(db: str | Path, execution_id: str) -> list[dict]:
    with closing(connect(db)) as conn:
        return [
            dict(row) for row in conn.execute(
                "SELECT seq, kind FROM events WHERE execution_id = ? ORDER BY seq",
                (execution_id,),
            )
        ]


def effect_seq(db: str | Path, execution_id: str) -> int | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT commit_seq FROM effects WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return row["commit_seq"] if row else None

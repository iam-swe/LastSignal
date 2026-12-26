"""SQLite test oracle: jobs, effect records and ordered observations."""
from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA = """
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
    return conn


def init_db(db: str | Path) -> None:
    with connect(db) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)


def record(conn: sqlite3.Connection, execution_id: str, kind: str) -> int:
    cursor = conn.execute(
        "INSERT INTO events(execution_id, kind) VALUES (?, ?)",
        (execution_id, kind),
    )
    return int(cursor.lastrowid)


def create_job(db: str | Path, execution_id: str) -> None:
    with connect(db) as conn:
        conn.execute(
            "INSERT INTO jobs(execution_id, state) VALUES (?, 'queued')",
            (execution_id,),
        )
        record(conn, execution_id, "job_accepted")


def get_state(db: str | Path, execution_id: str) -> str | None:
    with connect(db) as conn:
        row = conn.execute(
            "SELECT state FROM jobs WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return row["state"] if row else None


def mark_controller_cancelled(db: str | Path, execution_id: str) -> None:
    # Intentionally records only local controller state, not a revocation.
    with connect(db) as conn:
        record(conn, execution_id, "controller_cancelled")


def release_test_gate(db: str | Path, execution_id: str) -> None:
    with connect(db) as conn:
        conn.execute("UPDATE jobs SET gate_open = 1 WHERE execution_id = ?", (execution_id,))
        record(conn, execution_id, "test_gate_released")


def observations(db: str | Path, execution_id: str) -> list[dict]:
    with connect(db) as conn:
        return [
            dict(row) for row in conn.execute(
                "SELECT seq, kind FROM events WHERE execution_id = ? ORDER BY seq",
                (execution_id,),
            )
        ]


def effect_seq(db: str | Path, execution_id: str) -> int | None:
    with connect(db) as conn:
        row = conn.execute(
            "SELECT commit_seq FROM effects WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return row["commit_seq"] if row else None

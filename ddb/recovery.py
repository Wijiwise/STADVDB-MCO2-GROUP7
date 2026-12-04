"""Persistent SQLite-backed recovery queue (Member 3).

Implements the recovery contract required by `ddb.replication` and `webapp.router`:
  - enqueue(target_node, op, exc=None)
  - pending(node_id=None) -> int | dict[int, int]
  - catch_up(node_id) -> {"node": int, "replayed": int, "remaining": int}
"""
import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

from ddb import replication

_DEFAULT_DB = Path(__file__).resolve().parent.parent / "recovery_queue.db"
DB_PATH = Path(os.getenv("RECOVERY_DB_PATH", _DEFAULT_DB))

_lock = threading.Lock()


def _connect():
    conn = sqlite3.connect(str(DB_PATH), timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _init_db():
    with _lock:
        with _connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS recovery_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    target_node INTEGER NOT NULL,
                    op_json TEXT NOT NULL,
                    error_msg TEXT,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_recovery_target_id "
                "ON recovery_queue (target_node, id)"
            )


_init_db()


def enqueue(target_node, op, exc=None):
    """Persist a failed replication operation for `target_node` in FIFO order."""
    payload = json.dumps(op, sort_keys=True)
    created_at = datetime.now(timezone.utc).isoformat()
    error_msg = str(exc) if exc is not None else None

    with _lock:
        with _connect() as conn:
            conn.execute(
                """
                INSERT INTO recovery_queue (target_node, op_json, error_msg, status, created_at)
                VALUES (?, ?, ?, 'PENDING', ?)
                """,
                (int(target_node), payload, error_msg, created_at),
            )


def pending(node_id=None):
    """Return pending count for `node_id`, or {node_id: count} for all nodes with queued ops."""
    with _lock:
        with _connect() as conn:
            if node_id is not None:
                row = conn.execute(
                    "SELECT COUNT(*) AS c FROM recovery_queue WHERE target_node = ? AND status = 'PENDING'",
                    (int(node_id),),
                ).fetchone()
                return int(row["c"])

            rows = conn.execute(
                """
                SELECT target_node, COUNT(*) AS c
                FROM recovery_queue
                WHERE status = 'PENDING'
                GROUP BY target_node
                """
            ).fetchall()
            return {int(r["target_node"]): int(r["c"]) for r in rows}


def catch_up(node_id):
    """Replay queued operations for `node_id` in strict FIFO order until empty or node fails."""
    node_id = int(node_id)
    replayed = 0

    while True:
        with _lock:
            with _connect() as conn:
                row = conn.execute(
                    """
                    SELECT id, op_json
                    FROM recovery_queue
                    WHERE target_node = ? AND status = 'PENDING'
                    ORDER BY id ASC
                    LIMIT 1
                    """,
                    (node_id,),
                ).fetchone()

        if row is None:
            break

        queue_id = row["id"]
        op = json.loads(row["op_json"])

        try:
            # Idempotent: replication_meta (version, origin) skips duplicates/stale ops
            replication.apply_operation(node_id, op)
        except Exception:
            # Target node is still unreachable or failed mid-replay; stop and keep order intact
            break

        with _lock:
            with _connect() as conn:
                conn.execute("DELETE FROM recovery_queue WHERE id = ?", (queue_id,))
        replayed += 1

    return {
        "node": node_id,
        "replayed": replayed,
        "remaining": pending(node_id),
    }


def clear_all():
    """Helper for test cleanup: wipe all queued items."""
    with _lock:
        with _connect() as conn:
            conn.execute("DELETE FROM recovery_queue")
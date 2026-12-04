"""Placeholder for Member 3's recovery module.

Used ONLY when `ddb/recovery.py` does not exist yet. It implements the contract
the web app relies on, so the UI and simulation controls work today:

    enqueue(target_node, op, exc)  -> store a failed replication op (this is the
                                      handler passed to replication.set_failure_handler)
    pending(node_id=None)          -> int (for one node) or {node: count} (all nodes)
    catch_up(node_id)              -> {"node", "replayed", "remaining"}

In-memory only: the queue is lost on restart and is per-process. Member 3's real
version should persist it (table/file) and replace this one.
"""
import threading
from collections import defaultdict, deque

from ddb import replication

_queues = defaultdict(deque)
_lock = threading.Lock()


def enqueue(target, op, exc=None):
    with _lock:
        _queues[target].append(op)


def pending(node_id=None):
    with _lock:
        if node_id is None:
            return {n: len(q) for n, q in _queues.items() if q}
        return len(_queues[node_id])


def catch_up(node_id):
    replayed = 0
    while True:
        with _lock:
            if not _queues[node_id]:
                break
            op = _queues[node_id][0]
        try:
            replication.apply_operation(node_id, op)  # idempotent: version check skips duplicates
        except Exception:
            break  # node still unreachable; keep the rest queued
        with _lock:
            _queues[node_id].popleft()
        replayed += 1
    return {"node": node_id, "replayed": replayed, "remaining": pending(node_id)}

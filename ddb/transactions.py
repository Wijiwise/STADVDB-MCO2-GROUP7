import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pymysql

from . import config, replication, routing
from .nodes import NodeUnavailable, transaction


def read_item(node_id, item_id, hold_seconds=0.0):
    with transaction(node_id) as conn:
        with conn.cursor() as cur:
            first = replication._fetch_row(cur, item_id)
            second = None
            if hold_seconds:
                time.sleep(hold_seconds)
                second = replication._fetch_row(cur, item_id)
    return {
        "node": node_id,
        "first_read": first,
        "second_read": second,
        "repeatable": second is None or first == second,
    }


def snapshot(item_id):
    state = {}
    for node in routing.nodes_holding(item_id):
        try:
            with transaction(node) as conn:
                with conn.cursor() as cur:
                    row = replication._fetch_row(cur, item_id)
                    cur.execute(
                        "SELECT version, origin, deleted FROM replication_meta WHERE item_id = %s",
                        (item_id,),
                    )
                    meta = cur.fetchone()
            state[node] = {"row": row, "meta": meta}
        except (NodeUnavailable, pymysql.MySQLError) as exc:
            state[node] = {"error": str(exc)}
    return state


def check_consistency(item_id):
    state = snapshot(item_id)
    if any("error" in s for s in state.values()):
        return {"consistent": None, "state": state}
    rows = [s["row"] for s in state.values()]
    return {"consistent": rows[0] == rows[1], "state": state}


def _execute(spec):
    action = spec["action"]
    node = spec["node"]
    item_id = spec.get("item_id")
    hold = spec.get("hold", 0.0)
    if action == "read":
        return read_item(node, item_id, hold)
    if action == "update":
        return replication.update_item(node, item_id, spec["values"], hold)
    if action == "delete":
        return replication.delete_item(node, item_id, hold)
    if action == "insert":
        return replication.insert_item(
            node, spec["film_id"], spec["store_id"], spec.get("quantity", 10), spec.get("status", "AVAILABLE")
        )
    raise ValueError(f"unknown action: {action}")


def run_concurrent(specs):
    barrier = threading.Barrier(len(specs))
    t0 = time.time()

    def worker(index, spec):
        barrier.wait()
        time.sleep(spec.get("delay", 0.0))
        started = time.time() - t0
        try:
            result = _execute(spec)
            error = None
        except Exception as exc:
            result = None
            error = f"{type(exc).__name__}: {exc}"
        return {
            "index": index,
            "spec": spec,
            "started": round(started, 3),
            "finished": round(time.time() - t0, 3),
            "result": result,
            "error": error,
        }

    with ThreadPoolExecutor(max_workers=len(specs)) as pool:
        futures = [pool.submit(worker, i, s) for i, s in enumerate(specs)]
        return [f.result() for f in futures]

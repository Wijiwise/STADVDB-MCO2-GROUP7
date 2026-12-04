"""Automated Test Script for Global Failure and Recovery (Cases 1 to 4).

Executes each of the 4 recovery test cases 3 times (12 runs total), verifying:
- Case 1: Node 2/3 writes locally; replication to Central (Node 1) fails and queues.
- Case 2: Central (Node 1) recovers and replays missed writes to consistency.
- Case 3: Central (Node 1) writes via failover; replication to Shard (Node 2/3) fails and queues.
- Case 4: Shard (Node 2/3) recovers and replays missed writes to consistency.
"""
import json
import time
from datetime import datetime, timezone

from ddb import config, nodes, recovery, replication
from ddb.nodes import transaction
from webapp import router

RUNS_PER_CASE = 3
# Test items: item_id=1 belongs to Node 2 (store_id=1); item_id=2 belongs to Node 3 (store_id=2)
SHARD_A_ITEM = 1
SHARD_B_ITEM = 2


def _fetch_item(node_id, item_id):
    with transaction(node_id) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT item_id, film_id, store_id, quantity, status FROM inventory_item WHERE item_id = %s",
            (item_id,),
        )
        row = cur.fetchone()
        cur.execute(
            "SELECT version, origin, deleted FROM replication_meta WHERE item_id = %s",
            (item_id,),
        )
        meta = cur.fetchone()
        return {"row": row, "meta": meta}


def _reset_cluster():
    for n in config.ALL_NODES:
        nodes.set_down(n, False)
    recovery.clear_all()


def run_case_1_and_2(run_idx):
    """Case 1: Shard -> Central replication fails. Case 2: Central recovers & catches up."""
    _reset_cluster()
    target_item = SHARD_A_ITEM if run_idx % 2 == 1 else SHARD_B_ITEM
    shard_node = 2 if target_item == SHARD_A_ITEM else 3
    new_qty = 500 + run_idx

    # --- CASE 1: Crash Central (Node 1), write on Shard (Node 2 or 3) ---
    t0 = time.perf_counter()
    nodes.set_down(config.CENTRAL, True)

    write_res = router.update_item(target_item, {"quantity": new_qty})
    pending_central = recovery.pending(config.CENTRAL)
    shard_state = _fetch_item(shard_node, target_item)
    t_case1 = round((time.perf_counter() - t0) * 1000, 2)

    assert write_res["origin"] == shard_node, f"Expected origin {shard_node}, got {write_res}"
    assert write_res["replication"][0]["status"] == "failed", "Expected replication to Central to fail"
    assert pending_central == 1, f"Expected 1 queued op for Central, got {pending_central}"
    assert shard_state["row"]["quantity"] == new_qty, "Local shard write did not persist"

    case1_log = {
        "case": "Case 1 (Shard -> Central Replication Failure)",
        "run": run_idx,
        "origin_node": shard_node,
        "item_id": target_item,
        "new_quantity": new_qty,
        "central_queue_pending": pending_central,
        "duration_ms": t_case1,
        "passed": True,
    }

    # --- CASE 2: Bring Central (Node 1) back online & trigger catch-up ---
    t1 = time.perf_counter()
    nodes.set_down(config.CENTRAL, False)
    catchup_res = recovery.catch_up(config.CENTRAL)
    central_state = _fetch_item(config.CENTRAL, target_item)
    t_case2 = round((time.perf_counter() - t1) * 1000, 2)

    assert catchup_res == {"node": 1, "replayed": 1, "remaining": 0}, f"Unexpected catchup: {catchup_res}"
    assert central_state["row"] == shard_state["row"], "Central row mismatch after recovery"
    assert central_state["meta"] == shard_state["meta"], "Central replication_meta mismatch after recovery"

    case2_log = {
        "case": "Case 2 (Central Node Recovery & Catch-up)",
        "run": run_idx,
        "replayed": catchup_res["replayed"],
        "remaining": catchup_res["remaining"],
        "consistent": central_state["row"] == shard_state["row"],
        "duration_ms": t_case2,
        "passed": True,
    }
    return case1_log, case2_log


def run_case_3_and_4(run_idx):
    """Case 3: Central -> Shard replication fails. Case 4: Shard recovers & catches up."""
    _reset_cluster()
    target_item = SHARD_A_ITEM if run_idx % 2 == 1 else SHARD_B_ITEM
    shard_node = 2 if target_item == SHARD_A_ITEM else 3
    new_qty = 800 + run_idx

    # --- CASE 3: Crash Shard (Node 2 or 3), write fails over to Central (Node 1) ---
    t0 = time.perf_counter()
    nodes.set_down(shard_node, True)

    write_res = router.update_item(target_item, {"quantity": new_qty})
    pending_shard = recovery.pending(shard_node)
    central_state = _fetch_item(config.CENTRAL, target_item)
    # Verify read failover shields user from stale/down shard
    read_res = router.get_item(target_item)
    t_case3 = round((time.perf_counter() - t0) * 1000, 2)

    assert write_res["failover"] is True, "Expected write failover to Central"
    assert write_res["origin"] == config.CENTRAL, "Expected Central to commit failover write"
    assert write_res["replication"][0]["status"] == "failed", "Expected replication to Shard to fail"
    assert pending_shard == 1, f"Expected 1 queued op for Shard {shard_node}, got {pending_shard}"
    assert read_res["served_by"] == config.CENTRAL and read_res["row"]["quantity"] == new_qty
    assert central_state["row"]["quantity"] == new_qty

    case3_log = {
        "case": "Case 3 (Central -> Shard Replication Failure)",
        "run": run_idx,
        "target_shard": shard_node,
        "item_id": target_item,
        "new_quantity": new_qty,
        "shard_queue_pending": pending_shard,
        "failover_read_served_by": read_res["served_by"],
        "duration_ms": t_case3,
        "passed": True,
    }

    # --- CASE 4: Bring Shard (Node 2 or 3) back online & trigger catch-up ---
    t1 = time.perf_counter()
    nodes.set_down(shard_node, False)
    catchup_res = recovery.catch_up(shard_node)
    shard_state = _fetch_item(shard_node, target_item)
    t_case4 = round((time.perf_counter() - t1) * 1000, 2)

    assert catchup_res == {"node": shard_node, "replayed": 1, "remaining": 0}, f"Unexpected catchup: {catchup_res}"
    assert shard_state["row"] == central_state["row"], "Shard row mismatch after recovery"
    assert shard_state["meta"] == central_state["meta"], "Shard replication_meta mismatch after recovery"

    case4_log = {
        "case": "Case 4 (Shard Node Recovery & Catch-up)",
        "run": run_idx,
        "recovered_shard": shard_node,
        "replayed": catchup_res["replayed"],
        "remaining": catchup_res["remaining"],
        "consistent": shard_state["row"] == central_state["row"],
        "duration_ms": t_case4,
        "passed": True,
    }
    return case3_log, case4_log


def main():
    results = []
    print(f"=== STADVDB MCO2 Failure & Recovery Test Suite ({datetime.now(timezone.utc).isoformat()}) ===")
    for run_idx in range(1, RUNS_PER_CASE + 1):
        c1, c2 = run_case_1_and_2(run_idx)
        c3, c4 = run_case_3_and_4(run_idx)
        results.extend([c1, c2, c3, c4])
        for entry in (c1, c2, c3, c4):
            print(f"[PASS] Run {entry['run']} | {entry['case']} | {entry['duration_ms']} ms")

    with open("recovery_test_results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print("\nAll 12 test executions passed! Detailed logs saved to recovery_test_results.json")


if __name__ == "__main__":
    main()
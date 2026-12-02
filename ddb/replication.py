import time

import pymysql

from . import config, routing
from .nodes import NodeUnavailable, transaction

ROW_COLUMNS = ("item_id", "film_id", "store_id", "quantity", "status")
UPDATABLE = ("film_id", "quantity", "status")
RETRYABLE = (1205, 1213)

_failure_handler = None


class ItemNotFound(Exception):
    pass


class InvalidOperation(Exception):
    pass


def set_failure_handler(handler):
    global _failure_handler
    _failure_handler = handler


def with_retry(fn):
    attempt = 0
    while True:
        try:
            return fn()
        except pymysql.err.OperationalError as exc:
            code = exc.args[0] if exc.args else None
            attempt += 1
            if code not in RETRYABLE or attempt >= config.MAX_RETRIES:
                raise
            time.sleep(0.05 * attempt)


def _lock_meta(cur, item_id):
    cur.execute(
        "INSERT INTO replication_meta (item_id, version, origin, deleted) "
        "VALUES (%s, 0, 0, 0) ON DUPLICATE KEY UPDATE item_id = item_id",
        (item_id,),
    )
    cur.execute(
        "SELECT version, origin, deleted FROM replication_meta WHERE item_id = %s FOR UPDATE",
        (item_id,),
    )
    return cur.fetchone()


def _fetch_row(cur, item_id):
    cur.execute(
        "SELECT item_id, film_id, store_id, quantity, status FROM inventory_item WHERE item_id = %s",
        (item_id,),
    )
    return cur.fetchone()


def _write_meta(cur, item_id, version, origin, deleted):
    cur.execute(
        "UPDATE replication_meta SET version = %s, origin = %s, deleted = %s WHERE item_id = %s",
        (version, origin, int(deleted), item_id),
    )


def _make_op(action, item_id, row, version, origin):
    return {
        "action": action,
        "item_id": int(item_id),
        "row": None if row is None else {k: row[k] for k in ROW_COLUMNS},
        "version": int(version),
        "origin": int(origin),
    }


def resolve_origin(origin_node, item_id):
    owner = routing.owner_for_item(item_id)
    if origin_node == config.CENTRAL:
        return config.CENTRAL
    return owner


def targets_for(op):
    if op["origin"] == config.CENTRAL:
        return [routing.owner_for_item(op["item_id"])]
    return [config.CENTRAL]


def apply_operation(node_id, op):
    def run():
        with transaction(node_id) as conn:
            with conn.cursor() as cur:
                meta = _lock_meta(cur, op["item_id"])
                if (meta["version"], meta["origin"]) >= (op["version"], op["origin"]):
                    return "skipped"
                if op["action"] == "delete":
                    cur.execute("DELETE FROM inventory_item WHERE item_id = %s", (op["item_id"],))
                    _write_meta(cur, op["item_id"], op["version"], op["origin"], True)
                else:
                    row = op["row"]
                    cur.execute(
                        "INSERT INTO inventory_item (item_id, film_id, store_id, quantity, status) "
                        "VALUES (%s, %s, %s, %s, %s) "
                        "ON DUPLICATE KEY UPDATE film_id = VALUES(film_id), store_id = VALUES(store_id), "
                        "quantity = VALUES(quantity), status = VALUES(status)",
                        (row["item_id"], row["film_id"], row["store_id"], row["quantity"], row["status"]),
                    )
                    _write_meta(cur, op["item_id"], op["version"], op["origin"], False)
                return "applied"

    return with_retry(run)


def replicate(op):
    results = []
    for target in targets_for(op):
        try:
            outcome = apply_operation(target, op)
            results.append({"target": target, "status": outcome})
        except (NodeUnavailable, pymysql.MySQLError) as exc:
            results.append({"target": target, "status": "failed", "error": str(exc)})
            if _failure_handler is not None:
                _failure_handler(target, op, exc)
    return results


def _commit_local(node_id, item_id, action, values, hold_seconds):
    def run():
        with transaction(node_id) as conn:
            with conn.cursor() as cur:
                meta = _lock_meta(cur, item_id)
                row = _fetch_row(cur, item_id)
                if row is None:
                    raise ItemNotFound(f"item {item_id} not found on node {node_id}")
                if hold_seconds:
                    time.sleep(hold_seconds)
                if action == "update":
                    cur.execute(
                        "UPDATE inventory_item SET " + ", ".join(f"{k} = %s" for k in values) +
                        " WHERE item_id = %s",
                        (*values.values(), item_id),
                    )
                    row = {**row, **values}
                else:
                    cur.execute("DELETE FROM inventory_item WHERE item_id = %s", (item_id,))
                version = meta["version"] + 1
                _write_meta(cur, item_id, version, node_id, action == "delete")
                return _make_op(action, item_id, row, version, node_id)

    return with_retry(run)


def update_item(origin_node, item_id, values, hold_seconds=0.0):
    if not values or any(k not in UPDATABLE for k in values):
        raise InvalidOperation(f"only {', '.join(UPDATABLE)} can be updated")
    node = resolve_origin(origin_node, item_id)
    op = _commit_local(node, item_id, "update", dict(values), hold_seconds)
    return {"origin": node, "op": op, "replication": replicate(op)}


def delete_item(origin_node, item_id, hold_seconds=0.0):
    node = resolve_origin(origin_node, item_id)
    op = _commit_local(node, item_id, "delete", None, hold_seconds)
    return {"origin": node, "op": op, "replication": replicate(op)}


def insert_item(origin_node, film_id, store_id, quantity=10, status="AVAILABLE"):
    owner = routing.owner_for_store(store_id)

    def run():
        with transaction(owner) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO inventory_item (film_id, store_id, quantity, status) "
                    "VALUES (%s, %s, %s, %s)",
                    (film_id, store_id, quantity, status),
                )
                item_id = cur.lastrowid
                cur.execute(
                    "INSERT INTO replication_meta (item_id, version, origin, deleted) "
                    "VALUES (%s, 1, %s, 0)",
                    (item_id, owner),
                )
                row = _fetch_row(cur, item_id)
                return _make_op("insert", item_id, row, 1, owner)

    op = with_retry(run)
    return {"origin": owner, "op": op, "replication": replicate(op)}

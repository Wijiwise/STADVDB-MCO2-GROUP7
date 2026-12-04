"""Application-level sharding/routing (Member 4).

Fragmentation criterion: store_id  (store 1 -> Node 2 / Shard A, store 2 -> Node 3 / Shard B).
Node 1 (central) holds every row.

Read routing
  * by item_id  -> owning shard, then central
  * by store_id -> owning shard, then central
  * unfiltered  -> central, then merge of both shards
Write routing
  * update/delete -> owning shard commits first and replicates to central. If the
    shard is unreachable the write fails over to central, which commits and hands the
    shard's copy to the recovery queue (via replication's failure handler).
  * insert -> owning shard only (it allocates the item_id). Cannot fail over, see insert().
"""
import pymysql

from ddb import config, replication, routing
from ddb.nodes import NodeUnavailable, transaction

try:  # Member 3's module, once it exists
    from ddb import recovery
except ImportError:
    from . import recovery_stub as recovery

replication.set_failure_handler(recovery.enqueue)

COLS = "item_id, film_id, store_id, quantity, status"
STORES = (1, 2)


class AllNodesDown(Exception):
    pass


class BadRequest(Exception):
    pass


def _query(node, sql, args=()):
    with transaction(node) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()


def _order(nodes):
    """Prefer nodes with no pending (unreplayed) writes; they may hold stale data."""
    return sorted(nodes, key=lambda n: recovery.pending(n) > 0)


def _try_nodes(nodes, fn):
    last = None
    for n in _order(nodes):
        try:
            return n, fn(n)
        except (NodeUnavailable, pymysql.err.OperationalError) as exc:
            last = exc
    raise AllNodesDown(str(last))


# ---------------------------------------------------------------- reads
def get_item(item_id):
    owner = routing.owner_for_item(item_id)
    node, rows = _try_nodes(
        [owner, config.CENTRAL],
        lambda n: _query(n, f"SELECT {COLS} FROM inventory_item WHERE item_id=%s", (item_id,)),
    )
    return {"row": rows[0] if rows else None, "served_by": node, "failover": node != owner}


def _where(store_id, film_id, status):
    parts, args = [], []
    for col, val in (("store_id", store_id), ("film_id", film_id), ("status", status)):
        if val is not None:
            parts.append(f"{col}=%s")
            args.append(val)
    return (" WHERE " + " AND ".join(parts)) if parts else "", args


def list_items(store_id=None, film_id=None, status=None, limit=25, offset=0):
    limit, offset = max(1, min(limit, 200)), max(0, offset)
    where, args = _where(store_id, film_id, status)
    ids_sql = f"SELECT {COLS} FROM inventory_item{where} ORDER BY item_id LIMIT %s OFFSET %s"
    cnt_sql = f"SELECT COUNT(*) AS c FROM inventory_item{where}"

    def from_one(n):
        return (_query(n, ids_sql, (*args, limit, offset)), _query(n, cnt_sql, args)[0]["c"])

    if store_id is not None:
        first = routing.owner_for_store(store_id)
        node, (rows, total) = _try_nodes([first, config.CENTRAL], from_one)
        return {"rows": rows, "total": total, "served_by": [node], "failover": node != first}
    try:
        node, (rows, total) = _try_nodes([config.CENTRAL], from_one)
        return {"rows": rows, "total": total, "served_by": [node], "failover": False}
    except AllNodesDown:
        pass
    # central down: merge both shards (disjoint, so no de-duplication needed)
    merged, total = [], 0
    for shard in config.SHARDS:
        merged += _query(shard, ids_sql, (*args, offset + limit, 0))
        total += _query(shard, cnt_sql, args)[0]["c"]
    merged.sort(key=lambda r: r["item_id"])
    return {"rows": merged[offset:offset + limit], "total": total,
            "served_by": list(config.SHARDS), "failover": True}


# ---------------------------------------------------------------- writes
def _clean_values(values):
    out = {}
    for k, v in values.items():
        if k not in replication.UPDATABLE:
            raise BadRequest(f"only {', '.join(replication.UPDATABLE)} can be updated")
        out[k] = _validate(k, v)
    if not out:
        raise BadRequest("nothing to update")
    return out


def _validate(field, v):
    try:
        if field == "film_id":
            v = int(v)
            if not 1 <= v <= 32767:
                raise ValueError
        elif field == "store_id":
            v = int(v)
            if v not in STORES:
                raise ValueError
        elif field == "quantity":
            v = int(v)
            if v < 0:
                raise ValueError
        elif field == "status":
            v = str(v).strip()
            if not v or len(v) > 20:
                raise ValueError
    except (TypeError, ValueError):
        raise BadRequest(f"invalid {field}: {v!r}")
    return v


def _write_with_failover(fn, item_id):
    owner = routing.owner_for_item(item_id)
    try:
        res = fn(owner)
        failover = False
    except NodeUnavailable:
        try:
            res = fn(config.CENTRAL)
        except NodeUnavailable as exc:
            raise AllNodesDown(str(exc))
        failover = True
    res["failover"] = failover
    return res


def update_item(item_id, values, hold=0.0):
    values = _clean_values(values)
    return _write_with_failover(lambda n: replication.update_item(n, item_id, values, hold), item_id)


def delete_item(item_id, hold=0.0):
    return _write_with_failover(lambda n: replication.delete_item(n, item_id, hold), item_id)


def insert_item(film_id, store_id, quantity=10, status="AVAILABLE"):
    """The owning shard allocates item_id (odd on Node 2, even on Node 3).

    No failover: if central allocated the id while the shard is down, the shard's
    own counter could later hand out the same id. Fails with AllNodesDown instead.
    """
    film_id, store_id = _validate("film_id", film_id), _validate("store_id", store_id)
    quantity, status = _validate("quantity", quantity), _validate("status", status)
    owner = routing.owner_for_store(store_id)
    try:
        res = replication.insert_item(owner, film_id, store_id, quantity, status)
    except NodeUnavailable as exc:
        raise AllNodesDown(f"{exc}; inserts for store {store_id} need node {owner} to allocate the item_id")
    res["failover"] = False
    return res

"""Flask app: CRUD UI + simulation controls.  Run from the repo root:  python -m webapp.app"""
import os

import pymysql
import ngrok

from flask import Flask, jsonify, render_template, request

from ddb import config, nodes, replication, scenarios
from ddb.nodes import ISOLATION_LEVELS, NodeUnavailable

from . import router
from .router import recovery

app = Flask(__name__)


def connect_ngrok():
    port = int(os.getenv("APP_PORT", "8080"))
    forwarder = ngrok.forward(f"localhost:{port}", authtoken_from_env=True, domain="octagon-unshaved-uninjured.ngrok-free.dev")
    print(f"Available at: {forwarder.url()}")


connect_ngrok()


@app.errorhandler(Exception)
def handle(exc):
    table = [
        (router.BadRequest, 400), (replication.InvalidOperation, 400), (ValueError, 400),
        (replication.ItemNotFound, 404),
        (router.AllNodesDown, 503), (NodeUnavailable, 503),
        (pymysql.err.OperationalError, 409),  # lock timeout / deadlock after retries
    ]
    for cls, code in table:
        if isinstance(exc, cls):
            return jsonify(error=str(exc), type=type(exc).__name__), code
    app.logger.exception("unhandled")
    return jsonify(error=str(exc), type=type(exc).__name__), 500


def _int(name, default=None):
    v = request.args.get(name)
    if v in (None, ""):
        return default
    try:
        return int(v)
    except ValueError:
        raise router.BadRequest(f"{name} must be an integer")


@app.get("/")
def index():
    return render_template("index.html", isolation_levels=ISOLATION_LEVELS)


# ---- records ---------------------------------------------------------------
@app.get("/api/items")
def items():
    store = _int("store_id")
    if store is not None and store not in router.STORES:
        raise router.BadRequest("store_id must be 1 or 2")
    return jsonify(router.list_items(
        store, _int("film_id"), request.args.get("status") or None, _int("limit", 25), _int("offset", 0)))


@app.get("/api/items/<int:item_id>")
def item(item_id):
    res = router.get_item(item_id)
    if res["row"] is None:
        return jsonify(error=f"item {item_id} not found", **res), 404
    return jsonify(res)


@app.post("/api/items")
def create():
    b = request.get_json(force=True)
    return jsonify(router.insert_item(b.get("film_id"), b.get("store_id"),
                                      b.get("quantity", 10), b.get("status", "AVAILABLE"))), 201


@app.put("/api/items/<int:item_id>")
def update(item_id):
    b = request.get_json(force=True)
    return jsonify(router.update_item(item_id, {k: b[k] for k in replication.UPDATABLE if k in b}))


@app.delete("/api/items/<int:item_id>")
def delete(item_id):
    return jsonify(router.delete_item(item_id))


# ---- cluster status / crash simulation ----------------------------------------
@app.get("/api/status")
def status():
    out = {}
    pend = recovery.pending()
    for n in config.ALL_NODES:
        info = {"name": config.NODES[n]["name"], "simulated_down": nodes.is_down(n),
                "pending": pend.get(n, 0) if isinstance(pend, dict) else 0}
        try:
            with nodes.transaction(n) as conn, conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS c FROM inventory_item")
                info.update(up=True, rows=cur.fetchone()["c"])
        except (NodeUnavailable, pymysql.MySQLError) as exc:
            info.update(up=False, rows=None, reason=str(exc))
        out[n] = info
    return jsonify(nodes=out, isolation=config.ISOLATION_LEVEL)


@app.post("/api/nodes/<int:n>/crash")
def crash(n):
    _check_node(n)
    nodes.set_down(n, True)
    return jsonify(node=n, simulated_down=True)


@app.post("/api/nodes/<int:n>/recover")
def recover(n):
    _check_node(n)
    nodes.set_down(n, False)
    return jsonify(node=n, simulated_down=False, catch_up=recovery.catch_up(n))


def _check_node(n):
    if n not in config.ALL_NODES:
        raise router.BadRequest(f"unknown node {n}")


@app.post("/api/isolation")
def isolation():
    level = str(request.get_json(force=True).get("level", "")).upper()
    if level not in ISOLATION_LEVELS:
        raise router.BadRequest(f"level must be one of {ISOLATION_LEVELS}")
    config.ISOLATION_LEVEL = level  # nodes.connect reads this on every new connection
    return jsonify(isolation=level)


# ---- concurrency simulation (Member 2's scenarios) ---------------------------------
@app.post("/api/simulate/<int:case>")
def simulate(case):
    b = request.get_json(force=True)
    item_id = int(b["item_id"])
    hold = float(b.get("hold", 1.0))
    if case == 1:
        out = scenarios.case1_concurrent_reads(item_id, hold)
    elif case == 2:
        out = scenarios.case2_read_while_write(item_id, router._clean_values(b.get("values") or {"quantity": 777}), hold)
    elif case == 3:
        out = scenarios.case3_write_write(
            item_id,
            router._clean_values(b.get("central_values") or {"quantity": 111}),
            router._clean_values(b.get("shard_values") or {"quantity": 222}), hold)
    else:
        raise router.BadRequest("case must be 1, 2 or 3")
    return jsonify(out)


if __name__ == "__main__":
    app.run(host=os.getenv("APP_HOST", "0.0.0.0"), port=int(os.getenv("APP_PORT", "8080")), threaded=True)

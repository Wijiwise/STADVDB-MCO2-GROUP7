import threading
from contextlib import contextmanager

import pymysql
from pymysql.cursors import DictCursor

from . import config

ISOLATION_LEVELS = (
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)

_down = set()
_down_lock = threading.Lock()


class NodeUnavailable(Exception):
    def __init__(self, node_id, reason="unreachable"):
        super().__init__(f"node {node_id} {reason}")
        self.node_id = node_id


def set_down(node_id, down=True):
    with _down_lock:
        if down:
            _down.add(node_id)
        else:
            _down.discard(node_id)


def is_down(node_id):
    with _down_lock:
        return node_id in _down


def connect(node_id, isolation=None):
    if is_down(node_id):
        raise NodeUnavailable(node_id, "simulated down")
    level = (isolation or config.ISOLATION_LEVEL).upper()
    if level not in ISOLATION_LEVELS:
        raise ValueError(f"unsupported isolation level: {level}")
    cfg = config.NODES[node_id]
    try:
        conn = pymysql.connect(
            host=cfg["host"],
            port=cfg["port"],
            user=cfg["user"],
            password=cfg["password"],
            database=cfg["database"],
            connect_timeout=config.CONNECT_TIMEOUT,
            cursorclass=DictCursor,
            autocommit=True,
        )
    except pymysql.err.OperationalError as exc:
        raise NodeUnavailable(node_id) from exc
    offset = 1 if node_id == config.SHARDS[0] else 2
    with conn.cursor() as cur:
        cur.execute(f"SET SESSION TRANSACTION ISOLATION LEVEL {level}")
        cur.execute("SET SESSION innodb_lock_wait_timeout = %s", (config.LOCK_WAIT_TIMEOUT,))
        cur.execute("SET SESSION auto_increment_increment = 2")
        cur.execute("SET SESSION auto_increment_offset = %s", (offset,))
    return conn


@contextmanager
def transaction(node_id, isolation=None):
    conn = connect(node_id, isolation)
    try:
        conn.begin()
        yield conn
        conn.commit()
    except BaseException:
        try:
            conn.rollback()
        except pymysql.MySQLError:
            pass
        raise
    finally:
        try:
            conn.close()
        except pymysql.MySQLError:
            pass

import os

CENTRAL = 1
SHARDS = (2, 3)
ALL_NODES = (1, 2, 3)

_DEFAULT_PORTS = {1: "3309", 2: "3307", 3: "3308"}
_NAMES = {1: "central", 2: "shard-a", 3: "shard-b"}

NODES = {
    n: {
        "name": _NAMES[n],
        "host": os.getenv(f"NODE{n}_HOST", "localhost"),
        "port": int(os.getenv(f"NODE{n}_PORT", _DEFAULT_PORTS[n])),
        "user": os.getenv(f"NODE{n}_USER", "root"),
        "password": os.getenv(f"NODE{n}_PASSWORD", "rootpass"),
        "database": os.getenv(f"NODE{n}_DB", "sakila_mco2_db"),
    }
    for n in ALL_NODES
}

ISOLATION_LEVEL = os.getenv("ISOLATION_LEVEL", "REPEATABLE READ")
CONNECT_TIMEOUT = int(os.getenv("CONNECT_TIMEOUT", "3"))
LOCK_WAIT_TIMEOUT = int(os.getenv("LOCK_WAIT_TIMEOUT", "10"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))

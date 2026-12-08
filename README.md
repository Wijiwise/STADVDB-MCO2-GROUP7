# STADVDB MCO2 - 3-Node Homogeneous Distributed DB (MariaDB)

## Overview
Local 3-node homogeneous distributed database using Docker Compose and MariaDB 11.4. All nodes use the same engine/version and schema (`sakila_mco2_db.inventory_item`).

- `node1-central` (hera): all 20,000 rows from `mco2.sql`, `localhost:3309`
- `node2-shard-a` (artemis): Shard A, 10,000 rows, `localhost:3307`
- `node3-shard-b` (athena): Shard B, 10,000 rows, `localhost:3308`

## Files
- `mco2.sql` - original full dataset/schema (20,000 rows). **Not modified except fixing DB name typo to `sakila_mco2_db`.**
- `sql/shard_a.sql` - Shard A init script (`store_id = 1`)
- `sql/shard_b.sql` - Shard B init script (`store_id = 2`)
- `ddb/` - Python replication and concurrency layer (Member 2)
- `requirements.txt` - Python dependencies
- `compose.yaml` - 3-service Docker Compose setup

## Schema
Database: `sakila_mco2_db`  
Table: `inventory_item` (`ENGINE=InnoDB`)
- `item_id INT AUTO_INCREMENT PRIMARY KEY`
- `film_id SMALLINT NOT NULL`
- `store_id TINYINT NOT NULL`
- `quantity INT NOT NULL DEFAULT 10`
- `status VARCHAR(20) NOT NULL DEFAULT 'AVAILABLE'`

## Shard Split Rule (Disjoint, Exact)
Fragmentation criterion: `store_id`.
- **Shard A (`node2-shard-a`)**: `store_id = 1` (odd `item_id`) -> 10,000 rows
- **Shard B (`node3-shard-b`)**: `store_id = 2` (even `item_id`) -> 10,000 rows

`item_id` is explicit and identical on the central node and the owning shard (`item_id = n + 1` for seed key `n`). Shards never overlap, and shard A + shard B = central (20,000 rows). New rows get their `item_id` on the owning shard (odd on Node 2, even on Node 3) and are replicated to central with the same `item_id`.

`replication_meta(item_id, version, origin, deleted)` exists on every node and holds per-item replication state (not part of the 5 data columns).

## Docker Setup
Shared network: `mco2-net`  
Persistent volumes: `node1_data`, `node2_data`, `node3_data`  
Ports (host -> container 3306): `3309`, `3307`, `3308`

### Connection Details (for teammates)
| Node | Container | Host | Port | User | Password | Database |
|---|---|---:|---:|---|---|---|
| Central/Hera | `node1-central` | `localhost` | `3309` | `root` | `rootpass` | `sakila_mco2_db` |
| Shard A/Artemis | `node2-shard-a` | `localhost` | `3307` | `root` | `rootpass` | `sakila_mco2_db` |
| Shard B/Athena | `node3-shard-b` | `localhost` | `3308` | `root` | `rootpass` | `sakila_mco2_db` |

> If connecting from another machine, replace `localhost` with the host machine's LAN IP.

## Commands (PowerShell)

### 1) Start containers
```powershell
docker compose -f compose.yaml up -d
```

### 2) Check container/health status
```powershell
docker compose -f compose.yaml ps
```
Wait until all services are `healthy` (or running and accepting connections). Init SQL in `/docker-entrypoint-initdb.d` runs on first container initialization.

### 3) Verify row counts
```powershell
docker exec -i node1-central mariadb -uroot -prootpass -D sakila_mco2_db -e "SELECT COUNT(*) AS hera_count FROM inventory_item;"
docker exec -i node2-shard-a mariadb -uroot -prootpass -D sakila_mco2_db -e "SELECT COUNT(*) AS artemis_count FROM inventory_item;"
docker exec -i node3-shard-b mariadb -uroot -prootpass -D sakila_mco2_db -e "SELECT COUNT(*) AS athena_count FROM inventory_item;"
```
Expected: `20000`, `10000`, `10000`.

### 4) Verify shard disjointness (seed-key based)
Since shard files are generated from disjoint seed ranges `[0..9999]` and `[10000..19999]`, verify by comparing deterministic row fingerprints/counts per shard definition. A practical check is to confirm each shard has exactly 10,000 rows and the central has 20,000, and inspect min/max of generated pattern anchors:

```powershell
# Sanity: same schema and deterministic content pattern exists
docker exec -i node2-shard-a mariadb -uroot -prootpass -D sakila_mco2_db -e "SELECT COUNT(*) c, MIN(film_id) min_film, MAX(film_id) max_film, MIN(store_id) min_store, MAX(store_id) max_store FROM inventory_item;"
docker exec -i node3-shard-b mariadb -uroot -prootpass -D sakila_mco2_db -e "SELECT COUNT(*) c, MIN(film_id) min_film, MAX(film_id) max_film, MIN(store_id) min_store, MAX(store_id) max_store FROM inventory_item;"
docker exec -i node1-central mariadb -uroot -prootpass -D sakila_mco2_db -e "SELECT COUNT(*) c FROM inventory_item;"
```

For a strict disjointness proof by data partition rule, compare the shard SQL generators/ranges in `sql/shard_a.sql` and `sql/shard_b.sql` (no overlap in `n` ranges). If you need row-level overlap checks across nodes, use a common logical key (e.g., export seed/order or add a shard key column) before loading; current schema has no global natural key.

### 5) Manual import (only if needed)
Init scripts auto-run only on a fresh volume. To re-import manually:

```powershell
# Central (full)
Get-Content -Raw .\mco2.sql | docker exec -i node1-central mariadb -uroot -prootpass

# Shard A / Shard B
Get-Content -Raw .\sql\shard_a.sql | docker exec -i node2-shard-a mariadb -uroot -prootpass
Get-Content -Raw .\sql\shard_b.sql | docker exec -i node3-shard-b mariadb -uroot -prootpass
```

### 6) Reset everything (fresh re-init)
```powershell
docker compose -f compose.yaml down -v
docker compose -f compose.yaml up -d
```

## Notes
- `mco2.sql` is used directly for `node1-central` via Docker init mount.
- Shard files are derived from the same deterministic generator as `mco2.sql`, split by seed ranges.
- All nodes are homogeneous: MariaDB 11.4, same schema, same credentials/database name.


## Web app (Member 4)
```powershell
pip install -r requirements.txt
python -m webapp.app          # run from the repo root; http://localhost:8080
```
Env vars: `APP_HOST`, `APP_PORT` (default `8080`), plus the existing `NODE{1,2,3}_HOST/PORT/USER/PASSWORD/DB` from `ddb/config.py` (point these at the cloud VMs when deployed).

### Deploy with ngrok
Expose the local web app via the configured ngrok domain (requires `ngrok` Python SDK and a valid authtoken):
```powershell
cd "C:\Users\Acer\Desktop\STADVDB\STADVDB MCO2"
$env:NGROK_AUTHTOKEN="<YOUR_NEW_TOKEN>"
python -m webapp.app
```
The app starts Flask on `APP_PORT` (default `8080`) and opens an ngrok tunnel to the same port. Keep this running in the same PowerShell session so the token is available to the process.

- `webapp/router.py` - application-level sharding/routing and failover. Reads by `item_id`/`store_id` go to the owning shard (fallback: central); unfiltered lists go to central (fallback: merge of both shards). Update/delete commit on the owning shard and replicate to central; if the shard is down they fail over to central and the shard's copy is queued. Insert needs the owning shard (it allocates `item_id`).
- `webapp/app.py` - REST API + simulation endpoints (`/api/nodes/<n>/crash|recover`, `/api/simulate/<1|2|3>`, `/api/isolation`).
- `webapp/templates/index.html` - UI (CRUD, node status, crash/recover, Case 1-3 runner, activity log).

### Contract with Member 3 (`ddb/recovery.py`)
The app uses `ddb.recovery` if present, else `webapp/recovery_stub.py` (in-memory placeholder). Required API:
`enqueue(target_node, op, exc)` (registered via `replication.set_failure_handler`), `pending(node_id=None)` (int for one node, `{node: count}` for all), `catch_up(node_id)` -> `{"node", "replayed", "remaining"}`.

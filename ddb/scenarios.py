import argparse
import json

from . import config, routing
from .transactions import check_consistency, run_concurrent, snapshot


def case1_concurrent_reads(item_id, hold=1.0):
    owner = routing.owner_for_item(item_id)
    specs = [
        {"node": config.CENTRAL, "action": "read", "item_id": item_id, "hold": hold},
        {"node": owner, "action": "read", "item_id": item_id, "hold": hold},
        {"node": config.CENTRAL, "action": "read", "item_id": item_id, "hold": hold},
    ]
    before = snapshot(item_id)
    runs = run_concurrent(specs)
    return {"case": 1, "before": before, "transactions": runs, "after": check_consistency(item_id)}


def case2_read_while_write(item_id, new_values, hold=1.5):
    owner = routing.owner_for_item(item_id)
    specs = [
        {"node": owner, "action": "update", "item_id": item_id, "values": new_values, "hold": hold},
        {"node": config.CENTRAL, "action": "read", "item_id": item_id, "hold": hold, "delay": 0.2},
        {"node": owner, "action": "read", "item_id": item_id, "hold": hold, "delay": 0.2},
    ]
    before = snapshot(item_id)
    runs = run_concurrent(specs)
    return {"case": 2, "before": before, "transactions": runs, "after": check_consistency(item_id)}


def case3_write_write(item_id, central_values, shard_values, hold=1.0):
    owner = routing.owner_for_item(item_id)
    specs = [
        {"node": config.CENTRAL, "action": "update", "item_id": item_id, "values": central_values, "hold": hold},
        {"node": owner, "action": "update", "item_id": item_id, "values": shard_values, "hold": hold},
    ]
    before = snapshot(item_id)
    runs = run_concurrent(specs)
    return {"case": 3, "before": before, "transactions": runs, "after": check_consistency(item_id)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("case", type=int, choices=(1, 2, 3))
    parser.add_argument("item_id", type=int)
    args = parser.parse_args()
    if args.case == 1:
        out = case1_concurrent_reads(args.item_id)
    elif args.case == 2:
        out = case2_read_while_write(args.item_id, {"quantity": 777})
    else:
        out = case3_write_write(args.item_id, {"quantity": 111}, {"quantity": 222})
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()

from . import config


def owner_for_store(store_id):
    return config.SHARDS[0] if int(store_id) == 1 else config.SHARDS[1]


def owner_for_item(item_id):
    return config.SHARDS[0] if int(item_id) % 2 == 1 else config.SHARDS[1]


def nodes_holding(item_id):
    return (config.CENTRAL, owner_for_item(item_id))

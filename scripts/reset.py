"""Put STOCK tickets back on sale and clear all orders, so every demo starts from the same state."""
from stack import ITEM_ID, STOCK, redis, sql, wait_for_drain


def main():
    # Let in-flight orders land first, or they would reappear right after the TRUNCATE
    wait_for_drain()
    redis("DEL", f"buyers:{ITEM_ID}")
    redis("SET", f"stock:{ITEM_ID}", str(STOCK))
    sql("TRUNCATE orders")
    print(f"Reset: {STOCK} x {ITEM_ID} on sale, 0 orders in the database.")


if __name__ == "__main__":
    main()

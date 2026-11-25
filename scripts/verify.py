"""Check the result of a flash sale: no overselling, no duplicate buyers, every reservation persisted."""
import sys

from stack import ITEM_ID, STOCK, redis, sql, wait_for_drain


def main():
    print("Waiting for consumers to drain Kafka...")
    drained = wait_for_drain()

    orders = int(sql("SELECT count(*) FROM orders"))
    buyers_in_db = int(sql("SELECT count(DISTINCT user_id) FROM orders"))
    stock_left = int(redis("GET", f"stock:{ITEM_ID}") or 0)
    reserved = int(redis("SCARD", f"buyers:{ITEM_ID}"))

    checks = [
        ("all orders written", drained),
        (f"no overselling: {orders} orders + {stock_left} left = {orders + stock_left} of {STOCK} tickets",
         orders + stock_left == STOCK),
        (f"no duplicate buyers: {buyers_in_db} distinct users for {orders} orders", buyers_in_db == orders),
        (f"every reservation became an order: {reserved} reserved, {orders} in the database", reserved == orders),
    ]

    print()
    print(f"Flash sale result for {ITEM_ID} ({STOCK} tickets)")
    for name, ok in checks:
        print(f"  [{'ok' if ok else 'FAIL'}] {name}")
    passed = all(ok for _, ok in checks)
    print("PASS" if passed else "FAIL")
    return passed


if __name__ == "__main__":
    sys.exit(0 if main() else 1)

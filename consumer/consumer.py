import asyncio
import json
import logging
import os
import signal
import uuid
from collections import Counter
from datetime import datetime

import asyncpg
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
DATABASE_URL = os.environ["DATABASE_URL"]
ORDERS_TOPIC = os.environ.get("ORDERS_TOPIC", "orders")
GROUP_ID = os.environ.get("GROUP_ID", "order-consumers")
# Simulated slow database: extra milliseconds per written row, so Kafka lag builds up (set only on Kubernetes)
PROCESS_DELAY_MS = int(os.environ.get("PROCESS_DELAY_MS", "0"))

INSERT_SQL = """
INSERT INTO orders (order_id, user_id, item_id, created_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (order_id) DO NOTHING
"""

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("consumer")


def parse(record):
    """Turn a Kafka record into an insert row, or None if the message is malformed."""
    try:
        m = json.loads(record.value)
        return (
            uuid.UUID(m["order_id"]),
            m["user_id"],
            m["item_id"],
            datetime.fromisoformat(m["created_at"]),
        )
    except (ValueError, KeyError, TypeError) as e:
        log.warning("skipping malformed message (partition %d, offset %d): %s", record.partition, record.offset, e)
        return None


async def process_batch(pool, batches):
    """Write one getmany() result to Postgres. Returns the number of rows and a count per partition."""
    rows = []
    per_partition = Counter()
    for tp, records in batches.items():
        for record in records:
            row = parse(record)
            if row is not None:
                rows.append(row)
                per_partition[tp.partition] += 1
    if rows:
        async with pool.acquire() as conn:
            await conn.executemany(INSERT_SQL, rows)
    return len(rows), per_partition


async def main():
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass  # Windows: Ctrl+C raises KeyboardInterrupt instead; uncommitted messages are redelivered

    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4)
    consumer = AIOKafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    log.info("consuming %s as group %s", ORDERS_TOPIC, GROUP_ID)

    try:
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=1000, max_records=500)
            if not batches:
                continue
            written, per_partition = await process_batch(pool, batches)
            await asyncio.sleep(PROCESS_DELAY_MS * written / 1000)
            # Commit only after the rows are in Postgres: a crash before this line means redelivery,
            # and ON CONFLICT makes redelivered orders harmless.
            try:
                await consumer.commit()
            except CommitFailedError:
                log.warning("commit failed during a rebalance; these messages will be redelivered")
                continue
            detail = ", ".join(f"p{p}:{n}" for p, n in sorted(per_partition.items()))
            log.info("wrote %d orders (%s)", written, detail)
    finally:
        log.info("shutting down")
        await consumer.stop()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())

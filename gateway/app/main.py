import json
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import redis.asyncio as redis
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
REDIS_URL = os.environ["REDIS_URL"]
ORDERS_TOPIC = os.environ.get("ORDERS_TOPIC", "orders")

LUA_SCRIPT = (Path(__file__).parent / "reserve.lua").read_text()

r = None
reserve = None
producer = None

@asynccontextmanager
async def lifespan(app):
    global r, reserve, producer

    # Blocking pool: under a burst, requests wait for a free connection instead of failing with
    # "Too many connections" (the default pool raises once 100 connections are in use)
    pool = redis.BlockingConnectionPool.from_url(REDIS_URL, max_connections=50, timeout=5)
    r = redis.Redis(connection_pool=pool)
    reserve = r.register_script(LUA_SCRIPT)
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")
    await producer.start()

    yield

    await producer.stop()
    await r.aclose()
    await pool.aclose()


app = FastAPI(lifespan=lifespan)

# Prometheus metrics on GET /metrics (scraped on Kubernetes, see k8s/monitoring/). Exact status codes
# instead of "2xx"/"4xx", so the dashboard can tell 202 accepted from 409 rejected; probes and
# scrapes are not counted as requests.
Instrumentator(
    should_group_status_codes=False,
    excluded_handlers=["/metrics", "/healthz"],
).instrument(app).expose(app, include_in_schema=False)


class OrderRequest(BaseModel):
    user_id: str
    item_id: str


@app.post("/orders")
async def create_order(req: OrderRequest):
    stock_key = f"stock:{req.item_id}"
    buyers_key = f"buyers:{req.item_id}"

    result = await reserve(keys=[stock_key, buyers_key], args=[req.user_id])

    if result == -1:
        return JSONResponse(status_code=409, content={"error": "duplicate"})
    if result == 0:
        return JSONResponse(status_code=409, content={"error": "sold_out"})

    order_id = str(uuid.uuid4())
    message = {
        "order_id": order_id,
        "user_id": req.user_id,
        "item_id": req.item_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        await producer.send_and_wait(
            ORDERS_TOPIC,
            key=order_id.encode(),
            value=json.dumps(message).encode(),
        )
    except Exception:
        # Kafka failed after Redis took the ticket: give it back, or it is lost forever
        # MULTI/EXEC: both undo steps apply together or not at all
        async with r.pipeline(transaction=True) as pipe:
            pipe.incr(stock_key)
            pipe.srem(buyers_key, req.user_id)
            await pipe.execute()
        return JSONResponse(status_code=503, content={"error": "unavailable"})

    return JSONResponse(status_code=202, content={"order_id": order_id})


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}

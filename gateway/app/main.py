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

    r = redis.from_url(REDIS_URL)
    reserve = r.register_script(LUA_SCRIPT)
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")
    await producer.start()

    yield

    await producer.stop()
    await r.aclose()


app = FastAPI(lifespan=lifespan)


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
        await r.incr(stock_key)
        await r.srem(buyers_key, req.user_id)
        return JSONResponse(status_code=503, content={"error": "unavailable"})

    return JSONResponse(status_code=202, content={"order_id": order_id})


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}

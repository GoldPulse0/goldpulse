import os
from typing import Any

import psycopg2
from psycopg2.extras import RealDictCursor
import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "goldpulse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "golduser")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "goldpass")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

app = FastAPI(title="GoldPulse API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def get_pg_conn():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def query_rows(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = get_pg_conn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            result: list[dict[str, Any]] = []
            for r in rows:
                item = dict(r)
                for k, v in item.items():
                    if hasattr(v, "isoformat"):
                        item[k] = v.isoformat()
                result.append(item)
            return result
    finally:
        conn.close()


def build_snapshot_from_db() -> dict[str, Any]:
    prices = query_rows("SELECT symbol, price, price_per_gram, change_pct, direction, ts AS recorded_at FROM gold_prices ORDER BY ts DESC LIMIT 45")
    news = query_rows("SELECT source, headline, url, sentiment, published_at FROM gold_news ORDER BY published_at DESC LIMIT 20")
    events = query_rows("SELECT to_char(event_time AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI \"UTC\"') AS event_time, event, impact FROM calendar_events WHERE event_time > now() - interval '1 day' ORDER BY calendar_events.event_time LIMIT 20")
    alerts = query_rows("SELECT message, created_at FROM alerts ORDER BY id DESC LIMIT 5")
    return {"prices": prices, "news": news, "events": events, "alerts": alerts}


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/snapshot")
def snapshot() -> dict[str, Any]:
    return build_snapshot_from_db()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    pubsub = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT).pubsub()
    await pubsub.subscribe("goldpulse")
    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                await websocket.send_text("update")
    except Exception:
        pass
    finally:
        await pubsub.aclose()

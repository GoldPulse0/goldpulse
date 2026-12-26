import csv, html, io, json, os, re, time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import pika, psycopg2, redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

QUEUE_ARGS = {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "batches.dead"}
TRUSTED = {"reuters": "Reuters", "bloomberg": "Bloomberg", "kitco": "Kitco",
           "fxstreet": "FXStreet", "world gold council": "World Gold Council"}
PROCESSED = Counter("batches_processed_total", "Batches processed")
FAILED = Counter("batches_failed_total", "Failed attempts")
ROWS = Counter("rows_written_total", "Rows written")
REJECTED = Counter("records_rejected_total", "Records rejected")
SECONDS = Histogram("batch_processing_seconds", "Processing time")
BUSY = Gauge("worker_busy", "1 while processing")
DELAY = float(os.getenv("DEMO_DELAY", "0"))


def db():
    return psycopg2.connect(host="postgres", dbname=os.environ["POSTGRES_DB"],
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])


def clean(text):
    return " ".join(re.sub(r"<[^>]+>", " ", html.unescape(text or "")).split())


def utc(epoch):
    return datetime.fromtimestamp(int(epoch), tz=timezone.utc)


def sentiment(headline):
    h = headline.lower()
    if re.search(r"\b(climbs?|rises?|gains?|jumps?|surges?|rall(y|ies)|higher)\b", h):
        return "bullish"
    if re.search(r"\b(slips?|falls?|drops?|declines?|sinks?|plunges?|lower)\b", h):
        return "bearish"
    return "neutral"


def save_price(cur, data, source, fetched):
    price = float(data.get("price") or 0)
    if price <= 0:
        REJECTED.inc()
        return
    ts = utc(fetched)
    cur.execute("SELECT price FROM gold_prices WHERE symbol='XAU/USD' AND ts < %s ORDER BY ts DESC LIMIT 1", (ts,))
    prev = cur.fetchone()
    pct = round((price - prev[0]) / prev[0] * 100, 4) if prev else 0.0
    direction = "RISE" if pct > 0 else "FALL" if pct < 0 else "FLAT"
    gram = price / 31.1034768
    cur.execute("INSERT INTO gold_prices VALUES ('XAU/USD',%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (source, price, round(gram, 4), round(gram * 11.6638038, 4), pct, direction, ts))
    ROWS.inc(cur.rowcount)
    cur.execute("SELECT price FROM gold_prices WHERE ts BETWEEN %s - interval '1 hour' AND %s ORDER BY ts LIMIT 1", (ts, ts))
    old = cur.fetchone()
    if old and abs(price - old[0]) / old[0] > 0.01:
        cur.execute("""INSERT INTO alerts (type, message) SELECT 'price_move', %s WHERE NOT EXISTS
            (SELECT 1 FROM alerts WHERE type='price_move' AND created_at > now() - interval '1 hour')""",
                    (f"Gold moved more than 1% in 1 hour (now {price:.2f} USD)",))


def save_news(cur, items):
    for publisher, title, url, published in items:
        title, url = clean(title), (url or "").strip()
        name = next((v for k, v in TRUSTED.items() if k in (publisher or "").lower()), None)
        if not (title and url and name):
            REJECTED.inc()
            continue
        if not re.search(r"\b(gold|bullion|xau)\b", title, re.I):
            continue
        cur.execute("INSERT INTO gold_news VALUES (%s,%s,%s,%s,%s) ON CONFLICT (url) DO NOTHING",
                    (title, name, url, sentiment(title), published))
        ROWS.inc(cur.rowcount)


def handle(cur, raw):
    source, body, fetched = raw["source"], raw["body"], raw["fetched_at"]
    if source in ("twelvedata", "goldapi"):
        save_price(cur, body, source, fetched)
    elif source == "finnhub":
        save_news(cur, [(n.get("source"), n.get("headline"), n.get("url"), utc(n.get("datetime") or fetched)) for n in body])
    elif source == "rss":
        items = ET.fromstring(body.strip()).findall(".//item")
        save_news(cur, [("FXStreet", i.findtext("title"), i.findtext("link"),
                         parsedate_to_datetime(i.findtext("pubDate")) if i.findtext("pubDate") else utc(fetched))
                        for i in items])
    elif source == "calendar":
        for r in csv.DictReader(io.StringIO(body)):
            when = datetime.strptime(r["date"].replace(" UTC", "").strip(), "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
            cur.execute("""INSERT INTO calendar_events VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT (event, event_time) DO UPDATE SET forecast=excluded.forecast, previous=excluded.previous""",
                        (clean(r["event"]), r.get("currency"), (r.get("impact") or "MEDIUM").upper(),
                         r.get("forecast"), r.get("previous"), when))
            ROWS.inc(cur.rowcount)


def on_message(ch, method, props, body):
    batch_id = body.decode()
    start = time.time()
    BUSY.set(1)
    attempts = 3
    conn = None
    try:
        conn = db()
        with conn, conn.cursor() as cur:
            cur.execute("UPDATE batches SET status='processing', attempts=attempts+1 WHERE id=%s RETURNING file_path, attempts", (batch_id,))
            path, attempts = cur.fetchone()
        time.sleep(DELAY)
        with conn, conn.cursor() as cur:
            with open(path, encoding="utf-8") as f:
                handle(cur, json.load(f))
            cur.execute("UPDATE batches SET status='done' WHERE id=%s", (batch_id,))
        # ack only after the database commit
        ch.basic_ack(method.delivery_tag)
        PROCESSED.inc()
        try:
            redis.Redis("redis").publish("goldpulse", batch_id)
        except redis.RedisError:
            pass
    except Exception as e:
        FAILED.inc()
        print(f"[worker] {batch_id} failed: {e}", flush=True)
        retry = attempts < 3
        try:
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE batches SET status=%s WHERE id=%s", ("pending" if retry else "failed", batch_id))
        except Exception:
            retry = True
        time.sleep(2)
        ch.basic_nack(method.delivery_tag, requeue=retry)
    finally:
        if conn:
            conn.close()
        BUSY.set(0)
        SECONDS.observe(time.time() - start)


def main():
    start_http_server(8001)
    while True:
        try:
            ch = pika.BlockingConnection(pika.ConnectionParameters("rabbitmq")).channel()
            ch.queue_declare("batches.dead", durable=True)
            ch.queue_declare("batches.raw", durable=True, arguments=QUEUE_ARGS)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume("batches.raw", on_message)
            print("[worker] Waiting for batches...", flush=True)
            ch.start_consuming()
        except Exception as e:
            print(f"[worker] retry: {e}", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    main()

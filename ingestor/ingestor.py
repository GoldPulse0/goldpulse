"""Collects raw data only. Workers do all cleaning."""
import hashlib, json, os, sys, time, uuid
import pika, psycopg2, requests

TD = os.getenv("TWELVEDATA_API_KEY", "").strip()
FH = os.getenv("FINNHUB_API_KEY", "").strip()
RAW, INBOX = "/staging/raw", "/staging/inbox"
QUEUE_ARGS = {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "batches.dead"}


def db():
    return psycopg2.connect(host="postgres", dbname=os.environ["POSTGRES_DB"],
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])


def publish(ids):
    conn = pika.BlockingConnection(pika.ConnectionParameters("rabbitmq"))
    ch = conn.channel()
    ch.queue_declare("batches.dead", durable=True)
    ch.queue_declare("batches.raw", durable=True, arguments=QUEUE_ARGS)
    for i in ids:
        ch.basic_publish("", "batches.raw", i, pika.BasicProperties(delivery_mode=2))
    conn.close()


def stage(source, body):
    batch_id = f"{source}-{int(time.time())}-{uuid.uuid4().hex[:6]}"
    path = f"{RAW}/{batch_id}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"source": source, "fetched_at": int(time.time()), "body": body}, f)
    with db() as c, c.cursor() as cur:
        cur.execute("INSERT INTO batches (id, source, file_path) VALUES (%s,%s,%s)", (batch_id, source, path))
    publish([batch_id])
    print(f"[ingestor] staged {batch_id}", flush=True)


def get(url, params=None):
    r = requests.get(url, params=params, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    return r


def price():
    try:
        data = get("https://api.twelvedata.com/price", {"symbol": "XAU/USD", "apikey": TD}).json()
        if "price" not in data:
            raise ValueError("no price (limit or key problem)")
        stage("twelvedata", data)
    except Exception as e:
        # Never print the exception text: it can contain the API key
        print(f"[ingestor] Twelve Data failed ({type(e).__name__}), using Gold-API", flush=True)
        stage("goldapi", get("https://api.gold-api.com/price/XAU").json())


def news():
    try:
        data = get("https://finnhub.io/api/v1/news", {"category": "general", "token": FH}).json()
        if not isinstance(data, list):
            raise ValueError("bad response")
        stage("finnhub", data)
    except Exception as e:
        print(f"[ingestor] Finnhub failed ({type(e).__name__}), using FXStreet RSS", flush=True)
        stage("rss", get("https://www.fxstreet.com/rss/news").text)


def calendar():
    for name in sorted(os.listdir(INBOX)):
        if not name.endswith(".csv"):
            continue
        with open(f"{INBOX}/{name}", encoding="utf-8-sig") as f:
            text = f.read()
        marker = f"/staging/.seen-{hashlib.sha256(text.encode()).hexdigest()[:16]}"
        if not os.path.exists(marker):
            stage("calendar", text)
            open(marker, "w").close()


def cleanup():
    for name in os.listdir(RAW):
        path = f"{RAW}/{name}"
        if time.time() - os.path.getmtime(path) > 7 * 86400:
            os.remove(path)


def run():
    os.makedirs(RAW, exist_ok=True)
    start = time.time()
    jobs = [price, calendar, cleanup]
    if time.gmtime().tm_min % 10 < 5 or "--all" in sys.argv:
        jobs.append(news)
    for job in jobs:
        try:
            job()
        except Exception as e:
            print(f"[ingestor] {job.__name__} error: {type(e).__name__}", flush=True)
    try:
        requests.post("http://pushgateway:9091/metrics/job/ingestor", timeout=3,
                      data=f"ingestor_last_run_timestamp {time.time()}\ningestor_run_seconds {time.time()-start}\n")
    except Exception:
        pass


def replay(n):
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT id FROM batches ORDER BY id DESC LIMIT 5")
        ids = [r[0] for r in cur.fetchall()]
    publish([ids[i % len(ids)] for i in range(n)])
    print(f"replayed {n} messages")


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "replay":
        replay(int(sys.argv[2]))
    else:
        run()

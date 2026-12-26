CREATE TABLE IF NOT EXISTS batches (
  id TEXT PRIMARY KEY, source TEXT NOT NULL, file_path TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','done','failed')),
  attempts INT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS gold_prices (
  symbol TEXT NOT NULL, source TEXT NOT NULL, price DOUBLE PRECISION NOT NULL,
  price_per_gram DOUBLE PRECISION, price_per_tola DOUBLE PRECISION,
  change_pct DOUBLE PRECISION, direction TEXT, ts TIMESTAMPTZ NOT NULL,
  UNIQUE (symbol, source, ts));
CREATE TABLE IF NOT EXISTS gold_news (
  headline TEXT NOT NULL, source TEXT NOT NULL, url TEXT NOT NULL UNIQUE,
  sentiment TEXT, published_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS calendar_events (
  event TEXT NOT NULL, currency TEXT, impact TEXT, forecast TEXT, previous TEXT,
  event_time TIMESTAMPTZ NOT NULL, UNIQUE (event, event_time));
CREATE TABLE IF NOT EXISTS alerts (
  id SERIAL PRIMARY KEY, type TEXT, message TEXT, created_at TIMESTAMPTZ DEFAULT now());

# GoldPulse: Live Gold Data Pipeline

A Data Engineering project that collects gold prices, market news and economic events, processes them through a message queue, and shows them on a live dashboard. Everything runs locally with Docker Compose.

## Features

- Gold price (XAU/USD) with PKR conversion, price chart and price-move alerts
- Gold news from trusted publishers, and an economic calendar
- Dark and Light mode dashboard with a rule-based chatbot (English and Roman Urdu)
- Parallel workers, retries and a dead-letter queue
- Monitoring with Prometheus and Grafana

## Architecture

```text
APIs / CSV -> Ingestor -> RabbitMQ -> Workers -> PostgreSQL -> API -> Dashboard
```

The ingestor runs every 5 minutes and saves raw data. Workers clean it and write it to the database. Redis tells the API when new data arrives, and the dashboard updates over WebSocket.

## Services

| Service | Purpose |
|---|---|
| ingestor | Collects raw data |
| rabbitmq | Message queue and dead-letter queue |
| worker | Cleans and stores data |
| postgres | Database |
| redis | Live update messages |
| api | FastAPI backend |
| gold-ui | Dashboard (Nginx) |
| pushgateway, prometheus, grafana | Monitoring |

## Data Sources

| Data | Main source | Backup |
|---|---|---|
| Gold price | Twelve Data | Gold-API |
| News | Finnhub | FXStreet RSS |
| Economic calendar | `staging/inbox/calendar.csv` | - |

## Setup

Requirements: Docker Desktop, Git and an internet connection.

```bash
git clone https://github.com/GoldPulse0/goldpulse.git
cd goldpulse
```

Copy `.env.example` to `.env` and add your Twelve Data and Finnhub API keys. **Never commit `.env`.**

```bash
docker compose up -d --build --scale worker=4
docker compose ps
```

| Page | Address |
|---|---|
| Dashboard | http://localhost:8080 |
| Grafana (`admin` / `admin`) | http://localhost:3000 |
| Prometheus alerts | http://localhost:9090/alerts |
| RabbitMQ | http://localhost:15672 |

To stop the project: `docker compose stop`

## Trying the Pipeline

```bash
# Fetch data now
docker compose exec ingestor python ingestor.py --all

# Send 40 messages again (scaling and duplicate handling)
docker compose exec ingestor python ingestor.py replay 40

# See queue sizes, including the dead-letter queue
docker compose exec rabbitmq rabbitmqctl list_queues name messages
```

## Notes

- Prices are international rates. Local shop rates can differ.
- The chatbot answers from the project's own data and does not give buy or sell advice.
- Calendar events are entered in the CSV by hand and should be checked against official sources.
- The background chart on the dashboard is decoration, not market data.

## Team

- Nawal Fatima (2025 AI 262)
- Tayyaba Maqsood (2025-AI-266)

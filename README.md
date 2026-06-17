# Real-time E-commerce Order Streaming Pipeline
### Kafka · PySpark Structured Streaming · PostgreSQL · Streamlit

> Simulates a real-time e-commerce order stream: a Python producer publishes events to Kafka, PySpark Structured Streaming consumes and aggregates them every 10 seconds, results sink to PostgreSQL, and a Streamlit dashboard shows live metrics auto-refreshing every 5 seconds.

[![Kafka](https://img.shields.io/badge/Kafka-7.5.0-black?style=flat-square)](https://kafka.apache.org)
[![Spark](https://img.shields.io/badge/PySpark-3.5.0-orange?style=flat-square)](https://spark.apache.org)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue?style=flat-square)](https://postgresql.org)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square)](https://docker.com)
[![Streamlit](https://img.shields.io/badge/Dashboard-Streamlit-red?style=flat-square)](https://streamlit.io)

---

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌──────────────────────────┐     ┌─────────────┐
│  Python Producer │────▶│  Kafka Topic │────▶│  PySpark Structured      │────▶│  PostgreSQL │
│  (orders_topic) │     │  orders_topic│     │  Streaming (10s batches) │     │  orders_db  │
└─────────────────┘     └──────────────┘     └──────────────────────────┘     └──────┬──────┘
                                                                                       │
                                                                               ┌───────▼──────┐
                                                                               │  Streamlit   │
                                                                               │  Dashboard   │
                                                                               │  (5s refresh)│
                                                                               └──────────────┘
```

---

## What this project demonstrates

| Skill | Tool | What you built |
|-------|------|----------------|
| Event streaming | Apache Kafka | Producer publishing 1 order/sec to a topic |
| Stream processing | PySpark Structured Streaming | Micro-batch consumer with JSON parsing and aggregations |
| Message brokering | Kafka + Zookeeper | Fault-tolerant distributed message queue |
| Sink database | PostgreSQL | 4 tables: orders, metrics, revenue_by_category, revenue_by_country |
| Live dashboard | Streamlit | Auto-refreshing KPIs, charts, and live order feed |
| Containerisation | Docker Compose | 6 services running with one command |
| Data modelling | SQL | Star-schema-style tables optimised for dashboard queries |

---

## Project structure

```
streaming_pipeline/
├── docker-compose.yml          ← spins up all 6 services
├── requirements.txt            ← Python dependencies
├── producer.py                 ← Kafka order event producer
├── dashboard.py                ← Streamlit live dashboard
├── submit_spark_job.sh         ← runs Spark job inside container
├── sql/
│   └── init.sql                ← PostgreSQL schema (auto-runs on startup)
└── spark_jobs/
    └── streaming_job.py        ← PySpark Structured Streaming consumer
```

---

## Step-by-step setup

### Prerequisites
- Docker Desktop (running)
- Python 3.10+
- 8GB+ RAM

### Step 1 — Start all services

```bash
cd streaming_pipeline
docker compose up -d
```

This starts 6 containers:
- `zookeeper` — Kafka coordination
- `kafka` — message broker (port 9092)
- `kafka-ui` — browser UI at http://localhost:8080
- `postgres` — order sink database (port 5432)
- `spark-master` — Spark UI at http://localhost:8181
- `spark-worker` — 2 cores, 2GB RAM

First run downloads ~2GB of images. Takes 3–5 minutes.

Wait for all containers to show healthy:
```bash
docker compose ps
```

### Step 2 — Install Python dependencies

```bash
python -m venv .venv
.venv\Scripts\activate   # Windows
pip install -r requirements.txt
```

### Step 3 — Start the Kafka producer

```bash
python producer.py
```

You should see orders being published every second. Open http://localhost:8080 (Kafka UI) to see messages arriving in the `orders_topic` topic.

### Step 4 — Submit the Spark Streaming job

Open a second terminal:

```bash
# Windows (PowerShell)
docker exec spark-master spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1 `
  --conf spark.sql.shuffle.partitions=4 `
  /opt/spark_jobs/streaming_job.py
```

Watch the logs — every 10 seconds you'll see `Batch N: processing X orders`.

Open http://localhost:8181 (Spark UI) to see the streaming query running.

### Step 5 — Launch the dashboard

Open a third terminal:

```bash
streamlit run dashboard.py
```

Open http://localhost:8501 — you'll see live KPIs, charts, and the order feed updating every 5 seconds.

### Step 6 — Verify data in PostgreSQL

```bash
docker exec -it postgres psql -U streaming -d orders_db -c "SELECT COUNT(*) FROM orders;"
docker exec -it postgres psql -U streaming -d orders_db -c "SELECT * FROM revenue_by_category ORDER BY total_revenue DESC;"
```

---

## What the dashboard shows

| Section | Content |
|---------|---------|
| KPI cards | Total orders, revenue, avg order value, max order, unique customers, countries |
| Revenue by category | Horizontal bar chart — Electronics, Clothing, Books, etc. |
| Revenue by country | Top 10 countries by revenue |
| Order volume timeline | Orders per minute line chart |
| Payment methods | Pie chart |
| Order status | Confirmed / Processing / Shipped breakdown |
| Live order feed | Latest 20 orders, updating every 5 seconds |

---

## Stopping the pipeline

```bash
# Stop producer and dashboard with Ctrl+C

# Stop all Docker containers
docker compose down

# Stop and remove all data (full reset)
docker compose down -v
```

---


## Contact

**Chandraditya Enishetty**
[LinkedIn](https://www.linkedin.com/in/chandraditya-enishetty) · [GitHub](https://github.com/chandraditya-enishetty)

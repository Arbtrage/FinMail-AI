# Gmail Data Engineering Platform

End-to-end data pipeline that ingests Gmail messages, extracts transactions, and builds analytics for spending insights. Raw data is stored immutably, cleansed rows land in PostgreSQL (OLTP), summaries sync to DuckDB (OLAP), and Apache Airflow orchestrates fetch → parse → load → sync → aggregate with retries, idempotency, and backfill support.

---

## Table of contents

- [Gmail Data Engineering Platform](#gmail-data-engineering-platform)
  - [Table of contents](#table-of-contents)
  - [Overview](#overview)
  - [Goals](#goals)
  - [Features](#features)
  - [Tech stack](#tech-stack)
    - [Design notes](#design-notes)
  - [Architecture](#architecture)
  - [Repository layout](#repository-layout)
  - [Example snippets](#example-snippets)
    - [Docker Compose (illustrative)](#docker-compose-illustrative)
    - [Airflow DAG (illustrative)](#airflow-dag-illustrative)
  - [Data model](#data-model)
  - [DAG and service mapping](#dag-and-service-mapping)
  - [Idempotency, checkpoints, and backfills](#idempotency-checkpoints-and-backfills)
  - [Testing](#testing)
    - [Unit](#unit)
    - [Integration](#integration)
    - [Load](#load)
    - [Synthetic data (sketch)](#synthetic-data-sketch)
    - [Results template](#results-template)
  - [Observability](#observability)
    - [Logging](#logging)
    - [Metrics (examples)](#metrics-examples)
    - [Prometheus scrape (illustrative)](#prometheus-scrape-illustrative)
    - [Alerts (examples)](#alerts-examples)
    - [Dashboards](#dashboards)
  - [CI/CD and deployment](#cicd-and-deployment)
    - [API Dockerfile (illustrative)](#api-dockerfile-illustrative)
    - [GitOps-style pipeline](#gitops-style-pipeline)
    - [Configuration](#configuration)
  - [Documentation and resume highlights](#documentation-and-resume-highlights)
    - [Resume bullets (templates)](#resume-bullets-templates)
  - [4-week roadmap](#4-week-roadmap)
    - [Week 1 — Environment and ingestion prototype](#week-1--environment-and-ingestion-prototype)
    - [Week 2 — Parsing and OLTP load](#week-2--parsing-and-oltp-load)
    - [Week 3 — Analytics and sync](#week-3--analytics-and-sync)
    - [Week 4 — Reliability, observability, testing](#week-4--reliability-observability-testing)
  - [Conclusion](#conclusion)

---

## Overview

The platform:

- Fetches labeled Gmail messages via the **Gmail API** (polling or optional Pub/Sub push).
- Persists **raw payloads** to immutable storage (local files partitioned by date, or S3-compatible MinIO).
- **Parses and validates** bodies (regex/heuristics; optional LLM for messy text).
- Loads **ACID** transaction rows into **PostgreSQL** with staging and upserts.
- **Syncs incrementally** to **DuckDB** for fast analytical queries and pre-aggregated summaries.
- Exposes a **Fastify (TypeScript)** API for transactions and analytics.

Design themes: **modularity**, **observability** (structured logs + Prometheus-style metrics), and **Docker/Compose** (Kubernetes optional). A synthetic load test target is on the order of **~1M emails** with sub-second-style analytics queries once warmed.

---

## Goals

| Goal | Description |
|------|-------------|
| **End-to-end pipeline** | Ingest Gmail and extract transaction data continuously and incrementally. |
| **Production reliability** | Duplicates, errors, and restarts handled via idempotency, checkpointing, retries, and backfills. |
| **Layered architecture** | Raw (immutable) → OLTP (Postgres) → OLAP (DuckDB), each with a clear role. |
| **Analytics and API** | Pre-compute summaries (e.g. monthly spend, categories) and serve via HTTP. |
| **Scalability** | Support tens of thousands to millions of emails; document load-test results. |
| **Observability** | Structured logging, metrics, and alerts for unattended operation. |
| **Extensibility** | Modular services in containers; optional Kafka for real-time paths later. |

---

## Features

- **Gmail ingestion** — Poll a label or use Pub/Sub watch; store raw JSON or full MIME/text.
- **Raw layer** — Immutable, partition-friendly storage for full replays and backfills.
- **Parsing and validation** — Extract amount, merchant, date; validate (e.g. `amount > 0`); dedupe by stable email id; DLQ or dead-letter table for bad rows.
- **Staging and OLTP** — Staging tables, batch/COPY where appropriate, dimensions + fact, SQL upserts.
- **OLAP** — DuckDB (often embedded from Python) with denormalized or summary tables for reporting.
- **REST API** — e.g. `GET /transactions?user_id=` and `GET /analytics/monthly-spend?user_id=` (Postgres + DuckDB).
- **Airflow** — DAG tasks: `fetch_emails`, `parse_and_load`, `sync_duckdb`, `compute_aggregates`, etc.; schedules (e.g. every 15 min), retries, backfills.
- **Incremental processing** — Watermarks / max PK; partial re-aggregation of affected windows.
- **Failure handling** — Retries, alerts (email/Sentry), optional audit table for run status.
- **Testing** — Unit, integration (small DAG run), and scale tests with synthetic data.
- **Deployment** — Docker Compose locally; optional Helm/Kubernetes in production.

---

## Tech stack

| Layer / service | Technology | Rationale |
|-----------------|------------|-----------|
| Ingestion | Python (`google-api-python-client`) | Strong Gmail/Google API ecosystem and fast iteration. |
| Parsing / ETL | Python (Pydantic, regex, optional NLP/LLM) | String processing, validation, and batch jobs fit Python well. |
| OLTP | PostgreSQL 13+ | ACID, mature tooling, JSONB when needed. |
| OLAP | DuckDB (Python-embedded) | Columnar, vectorized analytics; Parquet/Pandas-friendly; low ops locally. |
| API | TypeScript + Fastify | Types at the boundary; high throughput HTTP. |
| Orchestration | Apache Airflow 3.x | DAGs, dependencies, retries, backfills, metrics integration. |
| Streaming (optional) | Apache Kafka | Future real-time fan-out / decoupling. |
| Raw storage | Local FS or MinIO | Immutable blobs; S3 API for Compose-friendly dev. |
| Infra | Docker, Compose, (optional) K8s | Reproducible envs; path to production orchestration. |
| CI/CD | GitHub Actions (or Jenkins/GitLab) | Test, build, tag images, deploy. |
| Monitoring | Prometheus + Grafana; ELK or Loki | Metrics + centralized JSON logs. |
| Cache / queue (optional) | Redis | Celery executor or caching if needed later. |
| Auth | Gmail API + OAuth2 | Official API for mailbox read access. |

### Design notes

- **Fastify + TypeScript** — Performance and compile-time safety for API contracts.
- **DuckDB** — Embeddable OLAP without running a separate analytics server for early phases.
- **Split OLTP/OLAP** — OLTP optimized for many small writes; OLAP for heavy scans and aggregates without starving transactional workloads.
- **Airflow** — Widely used for batch ETL; built-in task and DAG observability hooks.
- **Docker Compose** — One manifest to boot Postgres, Airflow, and app services for local dev and integration tests.

---

## Architecture

The flow matches a common pattern: **ingest → process → serve**. A **star schema** centers a **transactions** fact table with dimensions such as **merchants** and **categories**. Observability is first-class: log each stage boundary and export counters/histograms (e.g. emails ingested, parse duration, task failures).

```mermaid
flowchart TD
    GmailAPI["Gmail API\n(poll or push)"] --> IngestionService["Ingestion service"]
    IngestionService --> RawStorage["Raw storage\n(JSON / MinIO)"]
    RawStorage --> ProcessingService["Processing\n(parse / validate)"]
    ProcessingService --> PostgresDB["PostgreSQL (OLTP)"]
    ProcessingService --> DuckDBDB["DuckDB (OLAP)"]
    PostgresDB --> AnalyticsService["Analytics service"]
    DuckDBDB --> AnalyticsService
    AnalyticsService --> APIServer["API (Fastify)"]
    APIServer --> Users["Clients / dashboard"]
```

*(On GitHub and many Markdown viewers, the diagram above renders from the Mermaid block.)*

---

## Repository layout

Recommended monorepo:

```text
gmail-data-platform/
│
├── apps/
│   │
│   ├── frontend/                     # Next.js / React dashboard
│   │   ├── components/
│   │   ├── pages/ / app/
│   │   ├── services/                 # API calls
│   │   └── utils/
│   │
│   ├── api/                          # Fastify (TypeScript)
│   │   ├── controllers/
│   │   │   ├── transactions.controller.ts
│   │   │   └── analytics.controller.ts
│   │   │
│   │   ├── routes/
│   │   │   ├── transactions.routes.ts
│   │   │   └── analytics.routes.ts
│   │   │
│   │   ├── services/
│   │   │   ├── transaction.service.ts
│   │   │   └── analytics.service.ts
│   │   │
│   │   ├── repositories/
│   │   │   ├── postgres.repo.ts
│   │   │   └── duckdb.repo.ts
│   │   │
│   │   ├── db/
│   │   │   ├── postgres.ts
│   │   │   └── duckdb.ts
│   │   │
│   │   ├── schemas/
│   │   └── main.ts
│   │
│   ├── data_pipeline/                # 🔥 Core data platform (own pyproject + uv.lock + .venv)
│   │   │
│   │   ├── ingestion/
│   │   │   ├── clients/
│   │   │   │   └── gmail_client.py
│   │   │   │
│   │   │   ├── core/
│   │   │   │   └── fetch_emails.py
│   │   │   │
│   │   │   ├── state/
│   │   │   │   └── checkpoint.py
│   │   │   │
│   │   │   ├── storage/
│   │   │   │   └── raw_writer.py
│   │   │   │
│   │   │   ├── models/
│   │   │   │   └── email_schema.py
│   │   │   │
│   │   │   ├── service.py            # entrypoint for Airflow
│   │   │   └── __init__.py
│   │   │
│   │   ├── processing/
│   │   │   ├── parsers/
│   │   │   │   ├── regex_parser.py
│   │   │   │   └── llm_parser.py
│   │   │   │
│   │   │   ├── validators/
│   │   │   │   └── transaction_validator.py
│   │   │   │
│   │   │   ├── transformers/
│   │   │   │   ├── merchant_normalizer.py
│   │   │   │   └── category_assigner.py
│   │   │   │
│   │   │   ├── loaders/
│   │   │   │   └── postgres_loader.py
│   │   │   │
│   │   │   ├── models/
│   │   │   │   └── transaction_schema.py
│   │   │   │
│   │   │   ├── service.py
│   │   │   └── __init__.py
│   │   │
│   │   ├── analytics/
│   │   │   ├── sync/
│   │   │   │   └── postgres_to_duckdb.py
│   │   │   │
│   │   │   ├── aggregations/
│   │   │   │   ├── monthly_spend.py
│   │   │   │   ├── category_spend.py
│   │   │   │   └── merchant_summary.py
│   │   │   │
│   │   │   ├── queries/
│   │   │   │   └── analytics_queries.sql
│   │   │   │
│   │   │   ├── models/
│   │   │   │   └── analytics_schema.py
│   │   │   │
│   │   │   ├── service.py
│   │   │   └── __init__.py
│   │   │
│   │   ├── common/                  # shared within data_pipeline
│   │   │   ├── db/
│   │   │   │   ├── postgres.py
│   │   │   │   └── duckdb.py
│   │   │   │
│   │   │   ├── config/
│   │   │   │   └── settings.py
│   │   │   │
│   │   │   ├── logging/
│   │   │   │   └── logger.py
│   │   │   │
│   │   │   └── utils/
│   │   │       └── helpers.py
│   │   │
│   │   ├── pipelines/               # Airflow DAGs for this app only
│   │   │   └── dags/
│   │   │       └── gmail_pipeline.py
│   │   ├── tests/                   # pytest (``uv run pytest`` from this folder)
│   │   ├── pyproject.toml
│   │   ├── uv.lock
│   │   └── env.example
│   │
│   └── ai/                          # future AI layer (optional)
│       ├── agents/
│       ├── embeddings/
│       └── service.py
│
├── infra/
│   ├── docker/
│   │   ├── airflow/
│   │   ├── postgres/
│   │   └── kafka/ (optional)
│   │
│   └── docker-compose.yml
│
├── scripts/
│   ├── generate_data.py             # load testing
│   └── backfill.py
│
├── CHANGELOG.md
├── README.md
└── .env
```

---

## Example snippets

### Docker Compose (illustrative)

```yaml
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: transactions
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
    volumes:
      - pgdata:/var/lib/postgresql/data

  airflow-scheduler:
    image: apache/airflow:3.2.0
    command: ["scheduler"]
    volumes:
      - ./apps/data_pipeline/pipelines/dags:/opt/airflow/dags
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
    depends_on:
      - postgres

  api:
    build: ./services/api
    ports:
      - "3000:3000"
    depends_on:
      - postgres

volumes:
  pgdata: {}
```

### Airflow DAG (illustrative)

```python
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from analytics.aggregations import compute_aggregations
from analytics.sync import sync_postgres_to_duckdb
from ingestion.gmail_client import fetch_emails
from processing.parser import parse_and_load

default_args = {
    "owner": "data-engineer",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "gmail_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/15 * * * *",
    default_args=default_args,
    catchup=False,
) as dag:
    task_fetch = PythonOperator(task_id="fetch_emails", python_callable=fetch_emails)
    task_parse = PythonOperator(task_id="parse_emails", python_callable=parse_and_load)
    task_sync = PythonOperator(task_id="sync_duckdb", python_callable=sync_postgres_to_duckdb)
    task_agg = PythonOperator(task_id="run_aggregations", python_callable=compute_aggregations)

    task_fetch >> task_parse >> task_sync >> task_agg
```

---

## Data model

Star schema in PostgreSQL (conceptual):

| Table | Columns (summary) | Notes |
|-------|-------------------|--------|
| `merchants` | `merchant_id` (PK), `name`, `category_id` (FK) | `UNIQUE(name)` for deduplication. |
| `categories` | `category_id` (PK), `name` | Lookup for classification. |
| `transactions` | `txn_id` (PK), `email_id` (unique), `user_id`, `merchant_id` (FK), `amount`, `currency`, `date`, `raw_json` (JSONB) | Fact table; unique on `email_id` for idempotency; index `date`, `user_id` for filters. |

**Idempotency** — Stable message id (e.g. RFC `Message-ID` / Gmail id) as `email_id` with a unique constraint prevents duplicate facts.

**Analytics** — Optional denormalized DuckDB table or materialized view joining facts to dimensions so heavy dashboards avoid repeated joins at query time.

---

## DAG and service mapping

| Task | Responsibility |
|------|----------------|
| `fetch_emails` | Gmail client: fetch since last checkpoint; write raw JSON/files. |
| `parse_and_load` | Parse body → validate → staging → upsert into `transactions`; failures → log / `transactions_dlq`. |
| `sync_postgres_to_duckdb` | Incremental export (watermark or max `txn_id`); append/merge into DuckDB. |
| `compute_aggregations` | SQL in DuckDB for monthly spend, by merchant, counts, etc. |
| API | Fastify reads Postgres for row-level data and DuckDB for aggregates (e.g. Prisma + `duckdb` Node binding or a thin Python sidecar — pick one consistent approach). |

**Data flow discipline** — Forward-only: no writes from DuckDB back into Postgres; ingestion does not skip straight to analytics tables.

---

## Idempotency, checkpoints, and backfills

- **Idempotency** — Unique `email_id` and `ON CONFLICT` upserts in Postgres; primary keys in DuckDB sync to avoid duplicate facts.
- **Checkpoints** — `last_fetched_timestamp` (file or table); aggregation watermarks for partial recompute.
- **Backfills** — Airflow date-range triggers; raw layer replay for code fixes without losing history.
- **Schema evolution** — Alembic (or similar) for Postgres; version DuckDB artifacts; tolerate missing new fields with defaults during rollout.

---

## Testing

### Unit

- **pytest** — Parsers, validators, DB helpers (mock Gmail and DB).
- **Jest** — API handlers and small TS utilities.

Target high coverage on pure functions and boundary validation.

### Integration

- Compose stack with Postgres + Airflow (and optional MinIO).
- Run DAG on hundreds of synthetic emails; assert row counts, uniqueness, and aggregate sanity.

### Load

- Scale runs: 10K → 100K → 1M → (optional) 5M synthetic emails.
- Record throughput, stage latencies, CPU/RAM, DB TPS, and error counts.
- API load: Locust or k6 if you expose public endpoints under test.

### Synthetic data (sketch)

```python
from faker import Faker

fake = Faker()
merchants = [fake.company() for _ in range(100)]

for i in range(1_000_000):
    date = fake.date_time_between(start_date="-1y", end_date="now")
    amount = round(fake.pyfloat(left_digits=3, right_digits=2, positive=True), 2)
    merchant = fake.random_element(merchants)
    email_id = fake.uuid4()
    body = f"Your order of ${amount} at {merchant} on {date.date()} was confirmed."
    email = {
        "email_id": email_id,
        "date": date.isoformat(),
        "merchant": merchant,
        "amount": amount,
        "body": body,
    }
    # write to file, Kafka, or DB loader
```

### Results template

| Scale (# emails) | Duration (s) | Throughput (emails/s) | DB inserts/s | Errors |
|------------------|--------------|------------------------|--------------|--------|
| 10,000 | | | | 0 |
| 100,000 | | | | 0 |
| 1,000,000 | | | | 0 |
| 5,000,000 | | | | |

---

## Observability

### Logging

Structured JSON, e.g.:

```json
{
  "timestamp": "2026-04-18T12:00:00Z",
  "service": "processing",
  "task": "parse_and_load",
  "user_id": 123,
  "status": "success",
  "emails_parsed": 250,
  "duration_ms": 12345
}
```

Ship to ELK, Loki, or a managed log stack.

### Metrics (examples)

| Metric | Type | Meaning |
|--------|------|---------|
| `emails_ingested_total` | Counter | Fetches from Gmail. |
| `emails_processed_total` | Counter | Parsed rows accepted. |
| `ingestion_failures_total` | Counter | API / auth failures. |
| `processing_duration_seconds` | Histogram | Parse + load latency. |
| `postgres_txn_rate` | Gauge | Writes per second (approx). |
| `duckdb_query_time_ms` | Histogram | Key aggregate query latency. |

Airflow exposes DAG/task metrics via StatsD/OpenTelemetry depending on configuration — wire into Prometheus.

### Prometheus scrape (illustrative)

```yaml
scrape_configs:
  - job_name: pipeline_services
    static_configs:
      - targets:
          - api:8000
          - ingestion:8001
          - processing:8002
          - analytics:8003
```

### Alerts (examples)

- `ingestion_failures_total` increases over a 5m window.
- Stage duration more than 5× rolling baseline.
- DAG run failures or stalled task counts.

### Dashboards

Grafana panels: emails/sec, error rates, histograms, Postgres exporter stats, node CPU/RAM.

> Unattended pipelines need explicit observability: instrument each hop and review dashboards regularly.

---

## CI/CD and deployment

### API Dockerfile (illustrative)

```dockerfile
FROM node:18-alpine
WORKDIR /app
COPY services/api/package*.json ./
RUN npm ci
COPY services/api .
RUN npm run build
EXPOSE 3000
CMD ["node", "dist/main.js"]
```

Python services: `python:3.10-slim` (or pinned minor), `pip install -r requirements.txt`, copy `services/*`.

### GitOps-style pipeline

1. Run **pytest** and **Jest**.
2. **Build** images tagged with git SHA.
3. **Push** to a registry (Docker Hub, ECR, GCR, etc.).
4. **Deploy** — Compose on a VM for demos; Kubernetes with migrations as Jobs for production.

### Configuration

Secrets via env or K8s secrets, for example:

- `GMAIL_CLIENT_ID`, `GMAIL_CLIENT_SECRET`, refresh tokens as appropriate.
- `DATABASE_URL`, `DUCKDB_PATH`, object-store credentials.

Airflow’s official Compose quickstart is a good reference for wiring the scheduler, metadata DB, and volumes.

---

## Documentation and resume highlights

When the repo is implementation-ready, keep this README focused on:

1. **What it does** and **how it is wired** (this document is the architecture spec until code lands).
2. **Exact** `docker compose up` / `make` commands and env var matrix.
3. **API** examples (`curl` / OpenAPI).
4. **Where** Airflow UI and Grafana live in dev.
5. **How to run** tests and load benchmarks, with **numbers** filled into the results table.

### Resume bullets (templates)

- Designed and implemented a production-style Gmail ETL pipeline (Docker, Airflow, Postgres, DuckDB) processing 1M+ synthetic emails to extract transactions and spend analytics.
- Built incremental sync and warehouse-style summaries; star-schema modeling with idempotent upserts on natural keys.
- Added CI/CD, Prometheus/Grafana-style observability, and reproducible load tests driven by synthetic generators.

---

## 4-week roadmap

### Week 1 — Environment and ingestion prototype

**Deliverables**

- Git repo, Compose with Postgres and Airflow.
- Gmail OAuth and `fetch_emails` writing raw payloads locally.
- Initial SQL migration for core tables.

**Checklist**

- [ ] Containers healthy (Postgres, Airflow, …).
- [ ] Gmail API credentials configured.
- [ ] `fetch_emails` stores sample messages.
- [ ] Unit tests for fetch utilities.

### Week 2 — Parsing and OLTP load

**Deliverables**

- Parser + validator (regex or NLP).
- Staging → `transactions` with duplicate handling.
- Minimal `GET /transactions` API.

**Checklist**

- [ ] `parse_and_load` module + tests.
- [ ] Staging and target tables verified in Postgres.
- [ ] Duplicate inserts handled correctly.
- [ ] API returns inserted rows.

### Week 3 — Analytics and sync

**Deliverables**

- Postgres → DuckDB incremental sync.
- Summary SQL (monthly spend, merchant rollups).
- Fastify routes under `/analytics/...`.
- Idempotent aggregation windows.

**Checklist**

- [ ] DuckDB populated; sync idempotent.
- [ ] Aggregation functions tested.
- [ ] Analytics endpoints match SQL truth.
- [ ] (Optional) starter Grafana panels.

### Week 4 — Reliability, observability, testing

**Deliverables**

- Retries, structured errors, DLQ path for poison messages.
- Prometheus metrics + log JSON schema.
- Unit + integration + documented load tests (10K–1M).
- README polish and demo dataset.

**Checklist**

- [ ] DAG retries and failure notifications.
- [ ] Metrics and dashboards wired.
- [ ] Load test completed with written results.
- [ ] README finalized; resume bullets updated.

Throughout: document decisions, keep diagrams current, and verify backfill and failure modes at each milestone.

---

## Conclusion

This platform demonstrates data engineering across **ingestion**, **modeling**, **orchestration**, **analytics**, and **serving**, with production-minded practices: containerized services, incremental processing, OLTP/OLAP split, and observable batch jobs. Executing the roadmap above yields a portfolio-grade system in roughly four weeks of focused work.

# OpsPilot — Multi-Tenant AI Incident Management & Autonomous RCA Platform

OpsPilot is a production-hardened, event-driven B2B SaaS platform that ingests service telemetry at scale, deduplicates incident storms, grounds **Gemini AI Root Cause Analysis (RCA)** with tenant-isolated **PostgreSQL `pgvector` RAG** (historical incidents + Markdown/PDF operational runbooks), and dispatches authenticated incident alerts via **n8n**.

Built on **FastAPI**, **PostgreSQL 16 + pgvector**, **Redis 7 (TLS)**, **Azure Event Hubs (Kafka protocol)**, **OpenTelemetry**, **Azure Container Apps + KEDA**, **Terraform**, and **GitHub Actions**.

---

## Live Production Screenshots (Azure `Italy North`)

### SRE Console (`/ui`) — Deduplicated Incident & Runbook-Grounded Gemini AI RCA
![OpsPilot SRE Console AI RCA](assets/ui-ai-rca.png)

### Automated Slack Alert (Event Hubs → Notification Adapter → Internal n8n → Slack)
![OpsPilot Slack AI RCA Alert](assets/slack-alert.png)

---

## Live Architecture (Azure `Italy North`)

```mermaid
flowchart LR
    Client["Client / SRE Console (/ui)"] -->|HTTPS + JWT| API["ca-opspilot-api\nFastAPI + OTel + Rate Limit"]
    API -->|TLS 1.2/1.3 + AUTH| Redis["opspilot-redis\n(VNet Internal)"]
    API -->|TLS 1.3 SQL| PG["opspilot-postgres\nPG16 + pgvector HNSW\n(VNet Internal + Azure Files Backup)"]
    API -->|SASL_SSL + HMAC-SHA256| EH["Azure Event Hubs Standard\n(Kafka Protocol · 6 Topics · 3 Partitions)"]

    EH -->|KEDA 1-5 replicas| IW["ca-opspilot-incident-worker\nSAVEPOINT Dedupe + DLQ"]
    EH -->|KEDA 1-5 replicas| AW["ca-opspilot-ai-worker\npgvector Incident+Runbook RAG + Gemini"]
    EH -->|KEDA 1-5 replicas| NW["ca-opspilot-notification-adapter\n5x Backoff + DLQ"]

    IW -->|TLS 1.3| PG
    AW -->|TLS 1.3| PG
    AW -->|HTTPS Structured JSON| Gemini["Gemini API\n(gemini-3.5-flash-lite + embedding-001)"]
    AW -->|SASL_SSL + HMAC| EH
    NW -->|HTTPS + X-Webhook-Secret| N8N["opspilot-n8n\n(VNet Internal · Isolated n8n_db)"]
```

---

## Core Engineering Capabilities

- **3-Layer Multi-Tenant Isolation & RBAC:** Fail-closed HS256 JWT (min 32-byte key), async `scrypt` password hashing + timing-equalizer dummy hash, tenant-scoped `UNIQUE(org_id, email)` (anti-squatting), SQLAlchemy `do_orm_execute` automatic `org_id` filter (`ContextVar`), explicit endpoint/worker ownership checks, and `Owner / Admin / Engineer / Viewer` RBAC.
- **Event-Driven Deduplication & Worker Resilience:** `UNIQUE(org_id, fingerprint) WHERE status = 'open'` partial unique index + SQL `SAVEPOINT` recovery guarantees 1 Incident per concurrent error storm; all 3 workers run manual Kafka offset commits (`enable_auto_commit=False`), exponential backoff retries (`tenacity`), and dead-letter topics (`telemetry_dlq`, `ai_analysis_dlq`, `notification_dlq`).
- **Dual pgvector RAG (Historical Incidents + Runbooks) & Prompt-Injection Defense:** Ingests Markdown/Text (`POST /runbooks`) and PDF (`POST /runbooks/pdf` via pure-Python `pypdf`) runbooks into 768-dim `pgvector` HNSW indexes. `ai_worker` retrieves top-3 tenant-scoped similar incidents + top-3 runbook chunks wrapped inside `<untrusted_evidence>`, `<untrusted_historical_rag>`, and `<untrusted_runbooks>` delimiters, then allowlist-filters `referans_olay_idleri` and `referans_runbook_idleri` against real database UUIDs.
- **Zero-Plaintext VNet Security:** Internal ECDSA P-256 PKI CA managed by Terraform; `hostnossl reject` on Postgres, `--port 0 --tls-port 6379` on Redis, `SASL_SSL` + HMAC-SHA256 (`x-opspilot-sig`) on Event Hubs, mandatory `X-Webhook-Secret` on internal n8n, 1 MiB pre-auth body limit (`HTTP 413`), protected `/metrics`, non-root Docker image with `--require-hashes`, and **0 OSV dependency advisories**.
- **Zero-Dependency Operational Console (`/ui`):** Single-file, no-build, no-CDN dark-mode SRE console served directly by FastAPI with strict CSP / `X-Frame-Options: DENY` / `nosniff`, `textContent`-only DOM rendering (zero `innerHTML`), `sessionStorage`-only JWT handling, Runbook Markdown/PDF uploader, and a one-click **"Simulate Bad Deployment"** end-to-end demo button.

---

## Live Production Verification & Reliability Proof (Azure `Italy North`)

Measured directly against the live Azure Container Apps environment (`run_tag: 5690c88c`) alongside 67 automated unit, security, AI-eval, and deterministic chaos tests (`pytest`):

| Verification Suite | Scope | Measured Result |
|---|---|---|
| **Telemetry Burst Ingestion** | 4 tenants × 5 concurrent Event Hubs writes (20 reqs) | **36.13 req/s** · p50 `541.8 ms` · p95 `550.0 ms` · p99 `551.0 ms` · **0% 5xx** (`20/20 HTTP 202`) |
| **Redis TLS Rate-Limit Shield** | 6th telemetry event in 10s tenant window | **`HTTP 429`** in `59.88 ms` |
| **Authenticated Read Load** | 60 concurrent `GET /incidents` queries | **55.10 req/s** · p50 `981.1 ms` · p95 `1054.5 ms` · p99 `1069.5 ms` · **0% 5xx** (`60/60 HTTP 200`) |
| **Live KEDA + Duplicate Storm E2E** | 5 concurrent duplicate events to Event Hubs | `ca-opspilot-incident-worker` scaled **2 → 3 replicas** · first incident in **`1.78s`**, all 5/5 evidences in **`6.22s`** · **1 Incident, 0 duplicates, 0 cross-tenant leaks** |
| **Deterministic Chaos Suite** | 5 failure drills (`tests/test_chaos_resilience.py`) | **5/5 PASSED** (20-event race, Redis outage graceful degrade, n8n 5xx → DLQ, LLM timeout → DLQ, mid-flight worker kill at-least-once recovery) |
| **AI Regression & Security Gate** | 6-scenario AI eval + Runbook/PDF + hardening suite | **67/67 PASSED** · `ruff` 0 errors · OSV `0 advisories` |

---

## FinOps Monthly Cost Breakdown (`Azure for Students` · `Italy North`)

| Component | Configuration | Est. Monthly Cost (USD) |
|---|---|---:|
| **Azure Event Hubs Standard** | 1 Throughput Unit, 6 Event Hubs × 3 partitions (Kafka) | ~\$22.00 |
| **Azure Container Apps (7 apps + 1 job)** | Consumption plan; scale-to-zero API, KEDA workers, VNet PG/Redis/n8n | ~\$18.00 – \$28.00 |
| **Azure Container Registry (Basic)** | Private image registry + `pgvector:pg16` mirror | ~\$5.00 |
| **Azure Storage & Log Analytics** | Terraform state + PG backup Azure Files + Container Apps logs | ~\$2.00 – \$4.00 |
| **Gemini API (`gemini-3.5-flash-lite`)** | Free / pay-as-you-go token tier | \$0.00 – \$2.00 |
| **Total (Active Dev/Demo Environment)** | | **~\$47 – \$61 / month** |

> **FinOps Note:** `terraform destroy` tears down compute and Event Hubs cleanly when demoing is paused; re-provisioning is fully automated via `terraform apply` + GitHub Actions CI/CD.

---

## Quickstart (Local Docker + FastAPI)

### Prerequisites
- Python 3.10+, Poetry 2.x, Docker Desktop

### 1. Start Local Infrastructure
```bash
docker compose up -d
```
Starts PostgreSQL 16 + pgvector (`:5444`), Redis 7 (`:6379`), Redpanda Kafka (`:9092`), Jaeger OTLP (`:4317` / UI `:16686`), and n8n (`:5678`).

### 2. Configure `.env` & Run Migrations
Create a `.env` file with `DATABASE_URL`, `REDIS_URL`, `KAFKA_BROKER_URL`, `JWT_SECRET_KEY` (>=32 chars), `KAFKA_MESSAGE_SECRET` (>=32 chars), `N8N_WEBHOOK_URL`, `N8N_WEBHOOK_SECRET`, and `GEMINI_API_KEY`.

```bash
poetry install
poetry run alembic upgrade head
```

### 3. Run API, Workers & Tests
```bash
# Terminal 1 — API + Operational Console (/ui)
poetry run uvicorn main:app --host 127.0.0.1 --port 8000 --reload

# Terminals 2–4 — Event-driven workers
poetry run python -m workers.incident_worker
poetry run python -m workers.ai_worker
poetry run python -m workers.notification_adapter

# Run full lint + 67-test verification suite
poetry run ruff check .
poetry run pytest -v
```

---

## 3-Minute Live Demo Walkthrough (`/ui`)

1. Open **`/ui`** (locally `http://127.0.0.1:8000/ui` or the live Azure Container App URL) and verify the top health bar shows **Postgres**, **Redis**, and **Event Hubs** green.
2. Click **"Yeni Kiracı (Demo)"** to create an isolated tenant + Owner session (`POST /auth/register`).
3. Click **"Simulate Bad Deployment (5-Event Burst + RAG)"**:
   - Registers `checkout-api` (`POST /services`).
   - Indexes a PostgreSQL Connection Pool Markdown runbook into `pgvector` (`POST /runbooks`).
   - Fires 5 concurrent duplicate errors into Event Hubs (`POST /telemetry/events`).
   - Deduplicates them into **1 Incident with 5 Evidences** and triggers **Gemini AI RCA** (`POST /incidents/{id}/analyze`) citing the indexed runbook UUID.
4. Inspect the structured RCA card (root cause, step-by-step remediation, confidence score, allowlisted runbook references), transition the incident lifecycle (`open → investigating → mitigated → resolved`), or upload a PDF runbook under **"Runbook Bilgi Tabanı (RAG)"**.

---

## API Surface Overview

| Group | Endpoints |
|---|---|
| **UI & Health** | `GET /ui`, `GET /health/live`, `GET /health/ready`, `GET /metrics` (protected) |
| **Auth & Tenancy** | `POST /auth/register`, `POST /auth/login`, `GET /auth/me`, `GET /organizations`, `POST /organizations/users` |
| **Services & Telemetry** | `GET /services`, `POST /services`, `POST /telemetry/events` |
| **Incidents & AI RCA** | `GET /incidents`, `POST /incidents`, `GET /incidents/{id}`, `PATCH /incidents/{id}`, `POST /incidents/{id}/analyze` |
| **Runbook RAG** | `GET /runbooks`, `POST /runbooks`, `POST /runbooks/pdf`, `GET /runbooks/{id}`, `DELETE /runbooks/{id}` |

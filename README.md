# SentinelTrade

**Real-time financial market surveillance and AI-assisted investigation platform.**

SentinelTrade is the project name; the GitHub repository is
[RiskMonitor](https://github.com/TanviC1314/RiskMonitor).

> **Independent portfolio project.** SentinelTrade is not affiliated with TD Securities or any
> other institution, uses no proprietary data, and does not reproduce any internal system.
> All trading data is synthetic.

## Project status

**The first end-to-end version works: a generated event travels through Kafka, a spoofing rule,
PostgreSQL and the API to an alert dashboard.** Milestones 1 to 4 are complete and 5 has started.
Features are listed as available only once they are implemented and tested.

![Alert detail with score breakdown and rule parameters](docs/images/alert-detail.jpg)

| Capability | Status |
| --- | --- |
| Architecture and design documents | Drafted |
| PostgreSQL and Kafka via Docker Compose | Verified locally, see [Deployment](docs/DEPLOYMENT.md) |
| Synthetic event generator | Implemented: normal flow, spoofing scenarios with labels, data faults, CLI |
| Kafka replay producer and ingestion (validation, deduplication, dead letters) | Implemented |
| PostgreSQL schema, migrations, idempotent persistence, dead-letter records | Implemented |
| Read-only API: alerts, events with lineage, accounts, instruments, data quality | Implemented, not yet authenticated |
| Spoofing rule, risk scoring, alerts with evidence, detection service | Implemented, [evaluated on synthetic data](docs/DETECTION_RULES.md#results-spoofing-rule) |
| Dashboard: alert queue and alert detail | Implemented |
| Layering, wash trading, unusual activity, pre-announcement rules; other dashboard pages | Planned |
| Machine learning, Spark, AI assistant, security, observability | Planned |

## Problem statement

Investment banks process large volumes of orders, executions, cancellations and account
activity. A small part of that activity may indicate market abuse. Static rule-based
surveillance struggles with multi-event patterns and tends to produce many false positives,
which analysts must then clear by hand.

SentinelTrade aims to:

1. Continuously ingest and validate trading events.
2. Detect potentially suspicious behaviour with configurable rules and machine learning.
3. Produce explainable risk scores and alerts with supporting evidence.
4. Give compliance analysts investigation and case management workflows.
5. Use AI to help analysts understand evidence.
6. Keep complete audit and lineage records.

**Alerts are indicators for human review.** The system never declares that anyone has committed
misconduct, and a risk score is not a probability of wrongdoing.

## Surveillance scenarios

| Scenario | What it looks for |
| --- | --- |
| Spoofing indicators | Unusually large orders cancelled quickly, with trading on the opposite side |
| Layering indicators | Several same-side orders at different price levels, then cancelled together |
| Wash trading indicators | Repeated trades between related accounts |
| Unusual trading activity | Volume, price or behaviour far from the historical baseline |
| Pre-announcement indicators | Unusual activity before a simulated material announcement |

Methods and limitations are described in [Detection rules](docs/DETECTION_RULES.md).

## Architecture

```mermaid
flowchart LR
    GEN[Synthetic event generator] --> K[(Kafka)]
    K --> ING[Ingestion and validation]
    ING --> PG[(PostgreSQL)]
    ING -- invalid --> DLQ[[dead-letter-events]]
    K --> DET[Rule engine]
    K --> SPK[Spark Structured Streaming]
    SPK --> PQ[(Parquet history)]
    SPK --> ML[Anomaly detection]
    DET --> RISK[Risk scoring]
    ML --> RISK
    RISK --> PG
    PG --> API[FastAPI]
    API --> UI[React dashboard]
    API --> MCP[MCP tools]
    MCP --> AI[Investigation assistant]
```

This is the target design. See [Architecture](ARCHITECTURE.md) for component responsibilities,
the database model and the Kafka topic design.

## Technology stack

| Area | Technology | Purpose |
| --- | --- | --- |
| Streaming | Apache Kafka | Durable, replayable, partitioned event log |
| Stream processing | Spark Structured Streaming | Event-time windows and feature engineering |
| Backend | Python 3.11, FastAPI, Pydantic | Services, validation, API |
| Storage | PostgreSQL, Parquet | Operational data and historical events |
| Cache | Redis (only if measurement shows a need) | API caching |
| Machine learning | scikit-learn (Isolation Forest), pandas | Anomaly detection |
| AI | LLM, embeddings, pgvector, MCP | Source-grounded investigation help |
| Frontend | React, TypeScript, Tailwind CSS, Recharts | Analyst interface |
| Operations | Docker Compose, GitHub Actions, OpenTelemetry, Prometheus, Grafana | Run, test, observe |
| Testing | pytest | Unit, integration and end-to-end tests |

Java/Spring Boot is not used: nothing in the design currently needs a second backend language.

## Roadmap

- [x] **M1 Foundation:** repository, documents, structure, Docker configuration
- [x] **M2 Synthetic data:** reference data, event schemas, order and execution generator, tests
- [x] **M3 Event streaming:** topics, producers, consumers, validation, dead letters, tests
- [x] **M4 Database and backend:** schema, migrations, persistence, FastAPI, tests
- [ ] **M5 Surveillance engine:** rules, risk scoring, explainable alerts (spoofing done)
- [ ] **M6 Machine learning:** features, Isolation Forest, evaluation, false-positive analysis
- [ ] **M7 Frontend:** overview, live surveillance, investigation, cases, data quality, admin
  (alert queue and alert detail done)
- [ ] **M8 AI:** RAG, MCP tools, grounded investigation assistant
- [ ] **M9 Production engineering:** auth, RBAC, audit, monitoring, deployment, CI, end-to-end tests

### MVP first

One thin end-to-end slice comes before breadth. It takes parts of M2 to M7:

`generator -> Kafka -> validation -> spoofing rule -> alert -> PostgreSQL -> FastAPI -> React`

with automated tests, verified by following a single event from ingestion to the screen.
A minimal CI workflow is added with the first code.

## Generate synthetic data

Needs Python 3.11. From the repository root:

```powershell
cd backend
py -3.11 -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev]"
.venv\Scripts\python -m sentineltrade.generator --seed 7 --duration 300 --spoofing 3 --out ..\data\demo
.venv\Scripts\python -m pytest
```

Output files and options are described in the [data dictionary](docs/DATA_DICTIONARY.md).

## Run the pipeline and API

After the setup above, copy `.env.example` to `.env` and set a password there for Docker Compose.
The Python services do not read `.env`, so set the same password in your shell too. From the
repository root:

```powershell
$env:POSTGRES_PASSWORD = "<the password in .env>"
docker compose up -d --wait postgres kafka
docker compose run --rm kafka-init
cd backend
.venv\Scripts\python -m sentineltrade.db upgrade
.venv\Scripts\python -m sentineltrade.generator --seed 7 --duration 300 --spoofing 3 --duplicate-rate 0.01 --missing-field-rate 0.005 --out ..\data\demo
.venv\Scripts\python -m sentineltrade.generator.replay ..\data\demo\events.jsonl
.venv\Scripts\python -m sentineltrade.ingestion --reference ..\data\demo\reference.json --database --idle-exit 5
.venv\Scripts\python -m sentineltrade.detection --reference ..\data\demo\reference.json --idle-exit 5
.venv\Scripts\python -m sentineltrade.api
```

The ingestion command prints how many records were accepted, rejected (by reason), late and
duplicated. The detection command reads the same topics and raises alerts. The last command serves
the API; open <http://127.0.0.1:8000/docs> and try `GET /api/v1/alerts`.

A database holds the reference data of one generator run. Loading a run made with a different
seed or size is refused; start with an empty database (`docker compose down -v`) instead.

## Open the dashboard

Needs Node.js 22. With the API running, in a second terminal from the repository root:

```powershell
cd frontend
npm ci
npm run dev
```

Open <http://127.0.0.1:5173>. The dev server forwards `/api` to the API, and both listen on the
local machine only.

![Alert queue](docs/images/alert-queue.jpg)

## Repository layout

```text
RiskMonitor/
  backend/
    src/sentineltrade/
      common/       shared event schemas, configuration, logging
      generator/    synthetic data
      ingestion/    Kafka consumers, validation, deduplication
      detection/    rules and risk scoring
      api/          FastAPI application
      db/           models and migrations
    tests/          unit and integration tests
  frontend/         React and TypeScript application
  infra/            container support scripts
  docs/             design and operations documents
```

Folders for Spark jobs, machine learning and the AI assistant are added when work on them starts.

## Documentation

| Document | Content |
| --- | --- |
| [Architecture](ARCHITECTURE.md) | Components, data model, topics, decisions |
| [Security](SECURITY.md) | Security model and reporting |
| [Development log](DEVELOPMENT_LOG.md) | What was built, decided and tested |
| [Data dictionary](docs/DATA_DICTIONARY.md) | Event schemas and reference data |
| [API documentation](docs/API_DOCUMENTATION.md) | Endpoints and examples |
| [Detection rules](docs/DETECTION_RULES.md) | Detection and evaluation methodology |
| [Threat model](docs/THREAT_MODEL.md) | Threats and mitigations |
| [Testing](docs/TESTING.md) | Test strategy |
| [Deployment](docs/DEPLOYMENT.md) | Running locally |

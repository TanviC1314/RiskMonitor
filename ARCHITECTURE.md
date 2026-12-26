# Architecture

Status: **proposed design**. Sections are revised as components are built and tested.

## 1. Principles

- The Kafka log carries events; PostgreSQL is the system of record for alerts and cases.
- Delivery is at-least-once, so every consumer must be idempotent.
- Detection reasons in **event time**, not arrival time.
- Ground-truth labels never travel with events, so detectors cannot see them.
- A person makes every investigation decision.
- A component is added only when it has a clear job.

## 2. Components

```mermaid
flowchart TB
    subgraph Sources
        GEN[Generator]
    end
    subgraph Stream
        K[(Kafka)]
    end
    subgraph Processing
        ING[Ingestion service]
        DET[Detection service]
        SPK[Spark jobs]
        ML[ML scoring]
    end
    subgraph Storage
        PG[(PostgreSQL + pgvector)]
        PQ[(Parquet)]
    end
    subgraph Serving
        API[FastAPI]
        UI[React]
        MCP[MCP server]
        LLM[LLM assistant]
    end
    GEN --> K
    K --> ING --> PG
    K --> DET --> PG
    K --> SPK --> PQ
    SPK --> ML --> PG
    PG --> API --> UI
    API --> LLM --> MCP --> API
```

| Component | Responsibility | Does not |
| --- | --- | --- |
| Generator | Produce seeded, configurable normal and suspicious activity, plus faulty records | Share labels with the pipeline |
| Ingestion service | Validate schema and consistency, deduplicate, persist, dead-letter failures | Detect abuse |
| Detection service | Keep short event-time windows per instrument, evaluate rules, emit alerts | Train models |
| Spark jobs | Windowed aggregates, historical baselines, features, Parquet history | Duplicate the rule logic |
| ML scoring | Isolation Forest and statistical anomaly scores over features | Decide alert outcomes alone |
| FastAPI | Authenticate, authorise, serve data and case workflow, write the audit log | Hold detection logic |
| React | Analyst interface | Enforce security (the API does) |
| MCP server | Expose read-only tools that call the same permission-checked service layer | Query the database around permissions |
| LLM assistant | Summarise retrieved evidence and cite event IDs | Close cases or decide outcomes |

## 3. Kafka topic design

| Topic | Key | Partitions | Retention | Producer | Consumers |
| --- | --- | --- | --- | --- | --- |
| `trading-orders` | instrument_id | 6 | 7 days | generator | ingestion, detection, spark |
| `trade-executions` | instrument_id | 6 | 7 days | generator | ingestion, detection, spark |
| `order-cancellations` | instrument_id | 6 | 7 days | generator | ingestion, detection, spark |
| `market-events` | instrument_id | 6 | 7 days | generator | ingestion, detection, spark |
| `account-events` | account_id | 3 | 7 days | generator | ingestion, spark |
| `surveillance-alerts` | account_id | 3 | 30 days | detection | API live feed |
| `dead-letter-events` | source topic | 3 | 30 days | any consumer | ingestion (records failures) |

`trading-orders` carries new orders and modifications. `market-events` carries price updates and
announcements.

**Ordering.** Kafka orders records only within one partition of one topic. A cancellation can
therefore be read before the order it cancels. The detection service must buffer and join by
`order_id` using event timestamps and must not assume arrival order.

**Co-partitioning.** The four instrument-keyed topics use the same key, partitioner and
partition count, and the detection consumers use a range assignor, so one instance receives all
data for the instruments it owns.

**Offsets and idempotency.** Offsets are committed only after the database transaction succeeds.
`event_id` is unique in the database, so redelivery has no effect. Alerts have a deterministic
`dedup_key` so replaying events does not create duplicate alerts.

**Alert publication.** An alert and an outbox row are written in one transaction. A publisher
sends outbox rows to `surveillance-alerts`, so the database and topic cannot silently diverge.

**Late events.** A configurable lateness is allowed per topic partition. Events later than that
are still processed, flagged `is_late`, and counted.

**Current state.** Ingestion writes each batch and its run counters in one transaction.
`event_id` is the primary key of each event table and inserts skip existing rows, so redelivery
after a crash stores nothing twice. Rejected records are kept once per topic, partition, offset
and content. The lateness watermark is held in memory and starts again after a restart.

The detection service reads the three trade topics independently of ingestion. It keeps one
detector per partition number, whose watermark is the slowest of the three topics less the allowed
lateness, and commits offsets one retention period behind it, so a restart rebuilds the state by
reading that stretch again. An alert and its evidence are written in one transaction, keyed so
that it is stored once. A very late event does not revise a window already judged. Publishing
alerts to `surveillance-alerts` through an outbox is not built yet.

## 4. Database model

Built so far: `account`, `trader`, `instrument`, `ingestion_run`, `trading_event`,
`market_event`, `account_event` and `dead_letter_event`. The rest of the diagram is planned;
account groups are currently a `group_id` column on `account`.

```mermaid
erDiagram
    ACCOUNT_GROUP ||--o{ ACCOUNT : relates
    ACCOUNT ||--o{ TRADING_EVENT : performs
    TRADER ||--o{ TRADING_EVENT : submits
    INSTRUMENT ||--o{ TRADING_EVENT : concerns
    INSTRUMENT ||--o{ MARKET_EVENT : has
    RULE ||--o{ RULE_VERSION : versioned_as
    ACCOUNT ||--o{ ALERT : subject_of
    INSTRUMENT ||--o{ ALERT : concerns
    ALERT ||--o{ ALERT_RULE_HIT : explains
    RULE_VERSION ||--o{ ALERT_RULE_HIT : applied_in
    ALERT ||--o{ ALERT_EVIDENCE : supported_by
    TRADING_EVENT ||--o{ ALERT_EVIDENCE : cited_in
    CASE_FILE ||--o{ CASE_ALERT : groups
    ALERT ||--o{ CASE_ALERT : included_in
    CASE_FILE ||--o{ CASE_NOTE : has
    CASE_FILE ||--o{ CASE_HISTORY : records
    APP_USER ||--o{ CASE_FILE : assigned
    APP_USER ||--o{ AUDIT_LOG : causes

    ACCOUNT {
        text account_id PK
        text group_id FK
        text account_type
    }
    INSTRUMENT {
        text instrument_id PK
        text symbol
        text currency
        text exchange
    }
    TRADING_EVENT {
        uuid event_id PK
        text account_id FK
        text instrument_id FK
        text order_id
        text event_type
        timestamptz event_ts
        timestamptz ingested_at
        text source
        boolean is_late
    }
    ALERT {
        uuid alert_id PK
        text dedup_key UK
        text category
        timestamptz detected_at
        numeric risk_score
        text severity
        jsonb score_breakdown
    }
    ALERT_RULE_HIT {
        uuid alert_id FK
        int rule_version_id FK
        jsonb evidence
    }
    CASE_FILE {
        uuid case_id PK
        text status
        text priority
        uuid assignee_id FK
    }
```

Supporting tables: `dead_letter_event`, `data_quality_issue`, `processing_job`, `outbox`,
`feature_snapshot` and `role`. Of these only `dead_letter_event` exists.

Planned indexes: `trading_event (instrument_id, event_ts)`, `(account_id, event_ts)`,
`(order_id)`; `alert (severity, detected_at)`, `(account_id, detected_at)`. Indexes are checked
against real query plans once data exists. The audit log is append-only: the application
database role gets no update or delete rights on it.

## 5. Data lineage

| Stage | Recorded |
| --- | --- |
| Source | `source`, `schema_version`, generator run ID |
| Ingestion | `ingested_at`, topic, partition, offset |
| Transformation | processing job and code version |
| Features | `feature_snapshot` with window and values |
| Detection | rule version and parameter values, model version |
| Alert | evidence event IDs and score breakdown |
| Decision | user, time, previous and new state, reason |

## 6. Decisions

| Decision | Reason | Trade-off |
| --- | --- | --- |
| Python only on the backend | One language across pipeline, ML and API | No Java demonstration |
| Rule engine is a pure Python library | Unit-testable without Kafka or Spark | Rule state lives in the service and needs rebuild on restart |
| Spark for features and baselines, not order-level rules | Spark suits windowed aggregation; order lifecycle rules suit keyed in-process state | Two processing paths to operate |
| Instrument-keyed partitions | Order book and cross-account patterns are per instrument | A very active instrument creates a hot partition |
| pgvector for retrieval | No separate vector database to secure and run | Less suited to very large corpora |
| MVP before Spark and ML | Prove the end-to-end path early | Early detection uses simple baselines |

## 7. Related documents

Event schemas: [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md).
API design: [docs/API_DOCUMENTATION.md](docs/API_DOCUMENTATION.md).
Detection methodology: [docs/DETECTION_RULES.md](docs/DETECTION_RULES.md).
Folder structure and milestones: [README.md](README.md).

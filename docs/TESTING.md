# Testing

Status: **unit tests (250) cover schemas, generator, validation, producer, consumer, database
settings, API request handling, the spoofing rule, scoring, the detection service and the metric
definitions; integration tests (25) run against real Kafka and PostgreSQL.** ML, end-to-end and
benchmark levels below are planned.

The dashboard has 11 tests for its API client, formatting and routing, run with Node's test
runner (`npm test` in `frontend/`); `npm run build` type-checks and builds it. A backend test
compares the dashboard's types with the API's schema. There are no automated browser tests yet:
the pages were checked by hand.

Run the current suite from `backend/`:

```powershell
.venv\Scripts\python -m pytest
.venv\Scripts\python -m ruff check .
.venv\Scripts\python -m ruff format --check .
```

Integration tests need Kafka with its topics, and PostgreSQL. From the repository root:

```powershell
$env:POSTGRES_PASSWORD = "<the password in .env>"
docker compose up -d --wait postgres kafka
docker compose run --rm kafka-init
cd backend
.venv\Scripts\python -m pytest -m integration
```

They create prefixed topics and temporary databases and delete them afterwards, and fail (not
skip) if a service is unreachable.

GitHub Actions runs three jobs on every push to `main` and on pull requests: backend lint, format
check and unit tests; dashboard tests and build; and the integration tests.

| Level | Scope | Tooling |
| --- | --- | --- |
| Unit | Schemas, generator, rules, scoring | pytest, no external services |
| Integration | Kafka, PostgreSQL, migrations | pytest against Compose services |
| API | Endpoints, validation, authentication, authorisation | pytest with FastAPI test client |
| ML evaluation | Repeatable metrics on seeded labelled data | pytest and an evaluation script |
| End to end | Event to alert to case | Compose stack |
| Benchmarks | Throughput and p50/p95 latency | Repeatable script recording hardware and settings |

## Rules

- Each detector is tested with suspicious, normal and near-threshold cases.
- Invalid, duplicate, late and out-of-order events are tested explicitly.
- Tests use fixed seeds.
- Redelivery is tested by crashing between the database commit and the offset commit.
- A test fails if the migrations and the declared tables differ.
- Generated streams are replayed by `tests/consistency.py`, which fails if any order, cancel or
  execution cannot be explained by the events before it.
- A number is published only with the command that reproduces it.

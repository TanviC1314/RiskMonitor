# Testing

Status: **unit tests (176) cover schemas, generator, validation, producer and consumer;
integration tests (5) run against a real Kafka broker.** Database, API, ML, end-to-end and
benchmark levels below are planned.

Run the current suite from `backend/`:

```powershell
.venv\Scripts\python -m pytest
.venv\Scripts\python -m ruff check .
.venv\Scripts\python -m ruff format --check .
```

Integration tests need Kafka with its topics. From the repository root:

```powershell
docker compose up -d --wait kafka
docker compose run --rm kafka-init
cd backend
.venv\Scripts\python -m pytest -m integration
```

They create prefixed topics and delete them afterwards, and fail (not skip) if the broker is
unreachable.

GitHub Actions runs lint, format check and unit tests in one job and the integration tests in
another, on every push to `main` and on pull requests.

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
- Generated streams are replayed by `tests/consistency.py`, which fails if any order, cancel or
  execution cannot be explained by the events before it.
- A number is published only with the command that reproduces it.

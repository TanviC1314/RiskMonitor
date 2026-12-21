# Testing

Status: **unit tests exist for the event schemas and the synthetic data generator** (135 tests).
Everything else below is planned.

Run the current suite from `backend/`:

```powershell
.venv\Scripts\python -m pytest
.venv\Scripts\python -m ruff check .
.venv\Scripts\python -m ruff format --check .
```

GitHub Actions runs the same three commands on every push to `main` and on pull requests.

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

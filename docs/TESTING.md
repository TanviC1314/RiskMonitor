# Testing

Status: **strategy only; there is no application code or test suite yet.**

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
- A number is published only with the command that reproduces it.

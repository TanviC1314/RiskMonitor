# Development log

Newest entries first.

## 2026-12-21: Synthetic data generator (Milestone 2)

**Implemented**

- Python project (pydantic, pytest, ruff) and event schemas for all seven event types.
- Seeded reference data: accounts with simulated related groups, traders, fictional instruments.
- An order-matching engine and a normal trading flow driven through it.
- Spoofing scenarios with ground-truth labels kept apart from events.
- Fault injection (duplicates, missing fields, invalid values, unknown references, late
  arrivals) with a fault manifest, and a command line tool.
- GitHub Actions workflow running lint, format check and tests.

**Technical decisions**

- Events come from a real matching process instead of random rows, so every execution has two
  orders behind it and cancels equal the open quantity. A replay checker in the tests enforces
  this.
- Scenario orders go through the same engine and are shielded from random normal-flow cancels.
- Labels and the fault manifest are separate files; the stream carries neither.
- Prices are `Decimal` and travel as strings; timestamps must carry a timezone.
- Scenario count is explicit (`--spoofing N`) for now. A single "proportion of suspicious
  activity" setting needs several scenario types to be meaningful, so it comes with Milestone 5.

**Tests performed**

- 135 unit tests pass; `ruff check` and `ruff format --check` are clean.
- Generator invariants held on every seed tried. A manual check of 100 spoofing scenarios over 20
  seeds found every large order cancelled, and one of 300 cycles without an opposite-side
  execution.
- Command line run: seed 7, 300 s, produced 19,328 records and 3 labelled scenarios.

**Problems encountered and fixes**

- A cancel of a partly filled market order was stamped before its own fills. The engine's clock
  now never moves backwards.
- That clock only advanced on fills, so an out-of-order request after a plain order was not
  clamped. It now advances on every emitted event (found by a unit test).
- Normal-flow cancels could remove a scenario's own order, leaving it without a scripted cancel
  and the label incomplete. Scenario orders are now protected.
- `schema_version` had a default, so records without it validated. It is now required (found by
  the fault tests).

**Not verified**

- The CI workflow was pushed but its first run has not been checked.

**Next task**

- Milestone 3: Kafka producer replaying the generated stream (including bursts), consumer with
  validation, deduplication and dead-letter routing, and integration tests against Compose.

**Commits:** `814fbd4`, `2730398`, `a203f5b`, `e69c595`, `d5b9828`, `504efb7`, `ac1bbfd`, `3e53494`

## 2026-12-04: Kafka verification

**Implemented:** no code or configuration changes; verification of the Compose stack.

**Tests performed** (`apache/kafka:3.9.1`)

- Broker healthy; `kafka-init` exited 0 and created all seven topics.
- Partition counts and retention match the design; a second run of `kafka-init` exited 0.
- One keyed record produced and consumed through the external listener, inside the container.
- Metadata request from the Windows host reached the broker, advertised as `localhost:9092`.
- Topics and the record survived `docker compose down` followed by `up`.

**Problems encountered:** none.

**Next task:** Milestone 2 (event schemas, reference data, seeded generator, unit tests,
minimal CI). Producing and consuming from host code is tested in Milestone 3.

**Commit:** this entry's own commit.

## 2026-12-04: Project foundation (Milestone 1)

**Implemented**

- Repository, README, folder structure, `.gitignore`, `.env.example`.
- Proposed architecture, topic design, data model, event schema, API design, detection
  methodology, security model and threat model.
- Docker Compose definition for PostgreSQL and Kafka, with a topic creation script.

**Technical decisions**

- Python only on the backend; no clear case for Java yet.
- Instrument-keyed, co-partitioned trade topics; consumers must tolerate a cancellation arriving
  before its order.
- Ground-truth labels are kept apart from events so evaluation is not contaminated.
- Evaluation metrics are defined before any detector exists.

**Tests performed**

- `docker compose config`: passed.
- PostgreSQL container: healthy, `select version()` returned 16.16.
- `bash -n infra/kafka/create-topics.sh`: passed.
- Relative documentation links checked.

**Problems encountered**

- The GitHub integration cannot create repositories (HTTP 403) and the GitHub CLI is not
  installed, so the remote repository has to be created by hand.
- The `apache/kafka:3.9.1` image is not on the development machine, so Kafka and the topic
  script have not been run.

**Fixes applied**

- The repository was created by hand under the name `RiskMonitor` (the project name stays
  SentinelTrade). The remote was pointed at it and the first four commits were pushed.

**Next task**

- Run Kafka and verify the topics.
- Milestone 2: event schemas, reference data and the seeded event generator with unit tests, and
  a minimal CI workflow.

**Commits:** `97055b2`, `4b9166f`, `ae92046`

# Development log

Newest entries first.

## 2026-12-24: Event streaming (Milestone 3)

**Implemented**

- Ingestion pipeline: schema and reference validation, deduplication, lateness, dead letters.
- Kafka producer replaying generated runs, with configurable speed and bursts.
- Ingestion consumer with retry and commit-after-handling, plus command line tools.
- JSON structured logging, integration tests and a CI job that runs them.

**Technical decisions**

- Validation has no Kafka dependency, so each rule is unit-tested directly.
- At-least-once delivery: offsets are committed only after accepted events are flushed and dead
  letters acknowledged. A failure stops the consumer rather than skipping records.
- An event id is remembered only after its event has been stored, so a failed write is retried.
- `murmur2_random` partitioning, for the same key placement as Java clients such as Spark.
- Deduplication is in memory until PostgreSQL provides a unique constraint (Milestone 4).

**Tests performed**

- 176 unit tests and 5 integration tests pass locally.
- End-to-end run (seed 7, 300 s, faults enabled): 19,328 records published; 18,901 accepted,
  183 duplicates, 244 rejected. Accepted events equalled the clean events exactly, none stored
  twice, and a second run with the same group read nothing. 356 of 369 injected late events were
  flagged and no other event was.
- Burst replay: a 30 s run at speed 5 took 6.0 s, and 4.22 s with a 10x burst over 10 s.

**Problems encountered and fixes**

- `--idle-exit` counted quiet time from start-up, so a slow group join could make the consumer
  exit before reading. It now counts from partition assignment (failing test written first).
- Integration tests took over three minutes because `localhost` resolved to IPv6 while Kafka was
  bound to IPv4. Kafka now advertises `127.0.0.1`; the suite took 38 s afterwards.
- CI failed on lint: the integration test file was committed without re-running ruff. The
  file was fixed; lint, format check and tests are now run together before committing.

**Next task**

- Milestone 4: PostgreSQL schema and migrations, a database sink, database-enforced
  idempotency, dead-letter recording, and the first FastAPI endpoints.

**Commits:** `4243b3a`, `882545a`, and the four after them up to `20e6424`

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

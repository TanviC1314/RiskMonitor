# Development log

Newest entries first.

## 2026-12-28: Alert dashboard (first end-to-end version)

**Implemented**

- React and TypeScript dashboard: alert queue with filters, paging and refresh; alert detail
  with explanation, score breakdown, rule parameters and evidence.
- A CI job for the dashboard.

**Technical decisions**

- Only React, Vite, TypeScript and Tailwind CSS. Routing and data loading are a few lines each,
  and tests use Node's runner.
- A backend test checks the TypeScript types against the API schema.

**Tests performed**

- 250 backend unit tests and 11 dashboard tests pass locally; type check and build pass.
- A 2,400 s run (seed 7) through Kafka and detection raised 25 alerts. In a browser: paging
  (with a second set of 34), the severity filter, the detail page, an unreachable API and
  recovery, light and dark themes, and a phone-width screen.

**Problems encountered and fixes**

- The explanation said an order was "placed" at its final size even when it had been enlarged
  later, and left out that the opposite-side trades could follow the cancellation. Found by
  reading an alert on screen; fixed with a test.

**Known limitations**

- No login, roles or masking. No automated browser tests.
- The queue is ordered by when alerts were raised, not by score.
- Alerts raised before the wording fix keep their original text.

**Next task:** the layering rule, with a labelled layering scenario in the generator.

**Commits:** `b2d4943`, `1f75371`, and this entry's commit.

## 2026-12-26: Spoofing detection and alerts (Milestone 5, first part)

**Implemented**

- Spoofing rule with per-instrument thresholds; risk score with a stored breakdown.
- Alert and evidence tables, a detection service on the trade topics, and alert endpoints.
- An evaluation command for the metrics defined before the rule was written.

**Technical decisions**

- The detector accepts events in any order; the service judges a window only when all three trade
  topics have passed it.
- Offsets are committed behind the watermark, so a restart rebuilds detector state.
- One alert per qualifying order. Grouping alerts belongs to case management.
- Alert ids are derived from the order, so replays add nothing.

**Tests performed**

- 244 unit tests and 25 integration tests pass locally; lint and format checks pass.
- Through real Kafka, the service raised the same alerts and scores as processing all events at
  once, and a second consumer group added none.
- `python -m sentineltrade.detection` on a fresh run (seed 7, 300 s): 8 alerts; two of the three
  scripted scenarios found, two alerts on ordinary flow.
- Evaluation on seeds 1000 to 1019: precision 0.74, recall 0.94, F1 0.83. See
  `docs/DETECTION_RULES.md`.

**Known limitations**

- Large orders that are more than 10% filled are missed.
- Detector state is in memory; a very late event does not revise a judged window.
- Alerts are not yet published to `surveillance-alerts`.
- Detection latency has not been measured.

**Next task:** the React alert dashboard, which completes the first end-to-end version.

**Commits:** `b04f7cd`, `15faed5`, `e21c3ec`, `7a9d0d0`, `1091ffc`, and this entry's commit.

## 2026-12-25: Database and API (Milestone 4)

**Implemented**

- PostgreSQL schema with lineage columns and indexes, an Alembic migration, and reference loading.
- A database sink for ingestion (`--database`) and dead-letter records.
- A read-only FastAPI service: events, accounts, instruments, data quality, health.

**Technical decisions**

- One table each for trading, market and account events, with real columns for what is queried
  and the validated event as JSONB.
- Idempotency is enforced by primary keys, not application memory. Counters are updated in the
  same transaction as the rows.
- Keyset pagination, so pages stay stable while events arrive.
- Loading reference data that conflicts with what is stored fails instead of overwriting it.

**Tests performed**

- 205 unit tests and 20 integration tests pass locally; lint and format checks pass.
- Generator output (seed 7, 300 s, with faults; 19,328 records) through Kafka into PostgreSQL:
  18,901 events stored (18,294 trading, 599 market, 8 account) and 244 dead letters. A second
  consumer group re-read every topic and stored nothing new.
- The API was started against that data and queried by hand.

**Problems encountered and fixes**

- A timestamp such as year 1 with a positive offset raised `OverflowError` past validation, which
  would have crashed ingestion on every restart. A bug from Milestone 3; now rejected.
- A NUL character in a headline or rejected record could not be stored in PostgreSQL. Headlines
  with control characters are rejected; NUL is replaced in stored dead letters.
- Port 5432 was held by another project's database. The default is now 55432.

**Known limitations**

- The API has no authentication, masking or rate limiting yet.
- `event_id` is unique within each event table, not across the three.

**Next task:** Milestone 5: the spoofing rule, alerts and their API.

**Commits:** `228b8d5`, `274b4a6`, `dce04b1`, `108342c`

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

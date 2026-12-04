# Development log

Newest entries first.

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

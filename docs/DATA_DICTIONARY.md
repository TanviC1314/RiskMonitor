# Data dictionary

Status: **implemented** as Pydantic models in `backend/src/sentineltrade/common/events.py`
(Milestone 2). The code is authoritative; this page explains it.

All data is synthetic. Identifiers such as `ACC-000123` refer to no real person or firm.

## Event envelope (every event)

| Field | Type | Notes |
| --- | --- | --- |
| `event_id` | UUID | Unique per event; the deduplication key |
| `event_type` | enum | See below |
| `schema_version` | integer | Starts at 1 |
| `event_ts` | ISO-8601 UTC | When it happened (event time) |
| `source` | identifier | Producing system and run, for example `generator-run-0001` |

`ingested_at`, topic, partition and offset are added by ingestion, not by the producer.

## Event types

| Type | Topic | Additional fields |
| --- | --- | --- |
| `ORDER_NEW` | `trading-orders` | order fields |
| `ORDER_MODIFY` | `trading-orders` | order fields with new price or quantity |
| `ORDER_CANCEL` | `order-cancellations` | order fields; quantity is the amount cancelled |
| `TRADE_EXECUTION` | `trade-executions` | order fields plus `trade_id`, `match_id` |
| `ACCOUNT_ACTIVITY` | `account-events` | `account_id`, `activity_type` |
| `MARKET_PRICE` | `market-events` | `instrument_id`, `bid`, `ask`, `last_price`, `currency`, `exchange` |
| `ANNOUNCEMENT` | `market-events` | `instrument_id`, `announcement_type`, `headline`, `materiality` |

## Order fields

| Field | Type | Rule |
| --- | --- | --- |
| `account_id` | string | Required; must exist in reference data |
| `trader_id` | string | Required |
| `instrument_id` | string | Required; must exist in reference data |
| `order_id` | string | Required |
| `side` | `BUY` or `SELL` | Required |
| `price` | decimal, sent as a string | Greater than 0 (indicative price for market orders) |
| `quantity` | integer | Greater than 0 |
| `currency` | ISO 4217 | Must match the instrument |
| `exchange` | string | Must match the instrument |
| `order_type` | `LIMIT` or `MARKET` | Required |

Prices are strings on the wire and `Decimal` in code to avoid floating-point rounding.

Identifiers (`account_id`, `order_id`, `source` and so on) are 1 to 64 characters from
`A-Z a-z 0-9 _ -`. Timestamps must include a timezone and are normalised to UTC. Unknown
fields are rejected. A price has at most 6 decimal places.

One execution event is emitted for each side of a match. The two share a `match_id`, which is
how trades between related accounts are found.

## Example

```json
{
  "event_id": "6f1c2a9e-3b7d-4c51-9a2e-0d8f5b7c1e44",
  "event_type": "ORDER_NEW",
  "schema_version": 1,
  "event_ts": "2026-01-15T10:32:04.125Z",
  "source": "generator-run-0001",
  "account_id": "ACC-000123",
  "trader_id": "TRD-0042",
  "instrument_id": "INS-007",
  "order_id": "ORD-00009182",
  "side": "BUY",
  "price": "101.25",
  "quantity": 5000,
  "currency": "EUR",
  "exchange": "XSIM",
  "order_type": "LIMIT"
}
```

## Reference data

| Entity | Fields |
| --- | --- |
| Account | `account_id`, `group_id` (simulated relationship), `account_type`, `base_currency` |
| Trader | `trader_id`, `desk` |
| Instrument | `instrument_id`, `symbol`, `currency`, `exchange`, `tick_size`, `reference_price`, `average_order_size` |

## Generating data

```powershell
cd backend
.venv\Scripts\python -m sentineltrade.generator --seed 7 --duration 300 --spoofing 3 `
  --duplicate-rate 0.01 --late-rate 0.02 --out ..\data\demo
```

The same arguments always produce byte-identical files. The output folder (git-ignored) holds:

| File | Content |
| --- | --- |
| `events.jsonl` | One delivery per line: `arrival_ts`, `topic`, `key`, `value` (the event). Sorted by arrival time |
| `labels.json` | Ground-truth scenario labels, for evaluation only |
| `faults.json` | Manifest of every injected data fault |
| `reference.json` | Accounts, traders and instruments |
| `config.json` | The settings used |

Normal flow comes from a small order-matching engine, so every execution has two real orders
behind it, both sides share a `match_id`, and a cancellation always equals the open quantity.
Accounts in the same simulated group never match each other, as with venue self-trade
prevention; wash-trading scenarios will be injected deliberately.

## Injected data faults

Applied to serialised records, with probabilities per event. The first three are mutually
exclusive; duplicates and late arrival are independent.

| Fault | What is injected | Expected handling |
| --- | --- | --- |
| `MISSING_FIELD` | One required field removed (`event_id` and `event_type` are never removed) | Dead-lettered with reason |
| `INVALID_VALUE` | Negative or zero quantity or price, bad side, lower-case currency, malformed or timezone-less timestamp | Dead-lettered with reason |
| `UNKNOWN_REFERENCE` | Valid schema, but an instrument or account that is not in reference data | Rejected by the consistency check, dead-lettered |
| `DUPLICATE` | The same record delivered again within 5 seconds | Ignored by `event_id`, counted |
| `LATE` | Arrival delayed 30 to 300 seconds (configurable) after event time | Stored, flagged `is_late` |

Bursts are a property of replay speed, not of the files: the producer creates them, for example
`--speed 5 --burst 60:20:10` sends seconds 60 to 80 of the run ten times faster.

## Ingestion outcomes

Checks run in this order: readable JSON, schema, event type matches topic, references
(account, instrument, currency and exchange, trader belongs to account), duplicate, lateness.

A rejected record is written to `dead-letter-events`, keyed by source topic:

| Field | Content |
| --- | --- |
| `reason` | `MALFORMED`, `SCHEMA_INVALID`, `TOPIC_MISMATCH`, `UNKNOWN_ACCOUNT`, `UNKNOWN_INSTRUMENT`, `INSTRUMENT_MISMATCH`, `TRADER_MISMATCH` |
| `detail` | Which field or value failed |
| `source_topic`, `partition`, `offset`, `key` | Where the record came from |
| `value` | The original record as text |
| `failed_at` | When it was rejected |

An accepted event is flagged late if it is more than 10 seconds (configurable) older than the
newest event already seen on the same topic partition. A delayed record with nothing newer
ahead of it is therefore not flagged.

## Ground-truth labels

The generator writes scenario labels to `labels.json`, never onto events. A label holds the
scenario ID, category, the subject accounts (not their counterparties), instrument, time range,
every order the scenario entered, and the events its script produced. So far only spoofing is
implemented; layering, wash trading, unusual activity and pre-announcement scenarios follow in
Milestone 5, together with the detectors.

## Database tables

Defined in `backend/src/sentineltrade/db/schema.py` and created by Alembic migrations.

| Table | Key | Content |
| --- | --- | --- |
| `account`, `trader`, `instrument` | their IDs | Reference data of one generator run |
| `trading_event` | `event_id` | Orders, modifications, cancellations, executions |
| `market_event` | `event_id` | Price updates and announcements |
| `account_event` | `event_id` | Account activity |
| `dead_letter_event` | `id`; unique by topic, partition, offset and content hash | Rejected records and why |
| `ingestion_run` | `run_id` | One row per consumer process: code version and counters |
| `alert` | `alert_id`; unique `dedup_key` | Category, account, instrument, times, score, severity, breakdown, rule parameters, explanation |
| `alert_evidence` | `alert_id`, `event_id` | A copy of each event behind an alert, with its role |

Every event table also holds its lineage: `source`, `schema_version`, `event_ts`,
`ingested_at`, `ingestion_run_id`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `is_late`,
and `payload` (the event as validated, as JSON). Money is `NUMERIC(24,6)`.

In `ingestion_run`, `accepted` counts events newly stored. `duplicates` also counts records
skipped because they were already stored, so re-reading a topic raises it.

In `dead_letter_event`, NUL characters in the original record are replaced with U+FFFD because
PostgreSQL text cannot hold them.

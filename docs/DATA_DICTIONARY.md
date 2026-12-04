# Data dictionary

Status: **draft contract**. It becomes authoritative when implemented as Pydantic models in
Milestone 2, with JSON Schema generated from them.

All data is synthetic. Identifiers such as `ACC-000123` refer to no real person or firm.

## Event envelope (every event)

| Field | Type | Notes |
| --- | --- | --- |
| `event_id` | UUID | Unique per event; the deduplication key |
| `event_type` | enum | See below |
| `schema_version` | integer | Starts at 1 |
| `event_ts` | ISO-8601 UTC | When it happened (event time) |
| `source` | string | Producing system and generator run ID |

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

One execution event is emitted for each side of a match. The two share a `match_id`, which is
how trades between related accounts are found.

## Example

```json
{
  "event_id": "6f1c2a9e-3b7d-4c51-9a2e-0d8f5b7c1e44",
  "event_type": "ORDER_NEW",
  "schema_version": 1,
  "event_ts": "2026-01-15T10:32:04.125Z",
  "source": "generator/run-0001",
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

## Injected data faults

| Fault | Expected handling |
| --- | --- |
| Duplicate event | Ignored by `event_id`, counted |
| Missing required field | Dead-lettered with reason |
| Invalid value (negative quantity, unknown instrument) | Dead-lettered with reason |
| Late arrival | Stored and flagged `is_late` |
| Burst | Absorbed by Kafka; consumer lag is measured |

## Ground-truth labels

The generator writes scenario labels (`scenario_id`, category, account, instrument, time range,
event IDs) to a separate file used only for evaluation. Labels are never placed on events.

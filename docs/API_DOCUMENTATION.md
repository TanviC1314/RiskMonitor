# API documentation

The running service publishes the full reference at `http://127.0.0.1:8000/docs` (OpenAPI).

```powershell
cd backend
.venv\Scripts\python -m sentineltrade.api
```

**Not yet authenticated.** The server only accepts loopback addresses until authentication and
roles are added (Milestone 9).

## Endpoints

| Endpoint | Returns |
| --- | --- |
| `GET /health` | The process is running |
| `GET /health/ready` | The database answers |
| `GET /api/v1/alerts` | Surveillance alerts, most recently raised first |
| `GET /api/v1/alerts/{alert_id}` | One alert with explanation, score breakdown, rule parameters and evidence |
| `GET /api/v1/events` | Order and execution events, newest first |
| `GET /api/v1/events/{event_id}` | Any event, including market and account events, with lineage |
| `GET /api/v1/accounts`, `/accounts/{account_id}` | Accounts; one account with its traders |
| `GET /api/v1/instruments`, `/instruments/{instrument_id}` | Instruments |
| `GET /api/v1/data-quality/summary` | Ingestion totals, rejections by reason, recent runs |
| `GET /api/v1/data-quality/dead-letters` | Rejected records, newest first |

## Conventions

- **Pagination:** `?limit=` (1 to 500, default 100) and `?cursor=`. Responses hold `items` and
  `next_cursor`, which is `null` on the last page.
- **Event filters:** `instrument_id`, `account_id`, `order_id`, `event_type`, `since`
  (inclusive) and `until` (exclusive). Times need a timezone, for example `2026-01-15T09:00:00Z`.
- **Alert filters:** `severity` (`LOW`, `MEDIUM`, `HIGH`), `account_id`, `instrument_id`,
  `min_score`, and `since` / `until` on the event time of the latest evidence.
- **Dead-letter filter:** `reason`.
- **Money:** prices are strings, so no precision is lost.
- **Request ID:** every response has an `X-Request-ID` header that matches a log line.
- **Errors:** one shape, without submitted values or internal details.

```json
{"error": {"code": "INVALID_REQUEST", "message": "request validation failed",
  "details": [{"field": "query.limit", "message": "Input should be less than or equal to 500"}]}}
```

| Status | Code |
| --- | --- |
| 400 | `INVALID_CURSOR` |
| 404 | `NOT_FOUND` |
| 405 | `METHOD_NOT_ALLOWED` |
| 422 | `INVALID_REQUEST` |
| 500 | `INTERNAL_ERROR` |
| 503 | `DATABASE_UNAVAILABLE` |

## Examples

```powershell
curl.exe "http://127.0.0.1:8000/api/v1/events?limit=1&event_type=ORDER_CANCEL"
```

```json
{"items": [{"event_id": "42996e29-e444-4757-8ba3-08341acc42bb", "event_type": "ORDER_CANCEL",
  "event_ts": "2026-01-15T09:04:59.942000Z", "account_id": "ACC-000014",
  "trader_id": "TRD-00027", "instrument_id": "INS-001", "order_id": "ORD-00008386",
  "side": "BUY", "price": "22.730000", "quantity": 530, "order_type": "LIMIT",
  "trade_id": null, "match_id": null, "is_late": false}],
 "next_cursor": "WyIyMDI2LTAxLTE1VDA5OjA0OjU5Ljk0MjAwMCswMDowMCIsICI0Mjk5..."}
```

`GET /api/v1/events/{event_id}` returns the event as validated and where it came from:

```json
{"event": {"event_type": "ORDER_CANCEL", "order_id": "ORD-00008386", "price": "22.73", "...": "..."},
 "lineage": {"source": "generator-seed-7", "schema_version": 1,
  "ingested_at": "2026-12-25T18:29:22.229410Z",
  "ingestion_run_id": "5c344a22-fc3f-46f9-ab29-385d0f2a043a",
  "kafka_topic": "order-cancellations", "kafka_partition": 2, "kafka_offset": 1063,
  "is_late": false}}
```

## Planned endpoints

| Area | Endpoints | Stage |
| --- | --- | --- |
| Rules | `GET /rules`, `PUT /rules/{id}` | M5 |
| Activity and history | `/accounts/{id}/activity`, `/instruments/{id}/timeline` | M7 |
| Cases | `GET, POST /cases`, `PATCH /cases/{id}`, `POST /cases/{id}/notes` | M7 |
| Assistant | `POST /assistant/query` | M8 |
| Auth and admin | `/auth/*`, `/users`, `/audit-log` | M9 |

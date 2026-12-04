# API documentation

Status: **design only; no endpoint exists yet.** Once the API is built, the generated OpenAPI
page is the reference and this document gives worked examples.

Base path: `/api/v1`. JSON throughout.

## Conventions

- Pagination: `?limit=50&cursor=...`; responses contain `items` and `next_cursor`.
- Filtering: query parameters such as `account_id`, `instrument_id`, `from`, `to`.
- Errors: `{"error": {"code": "...", "message": "...", "request_id": "..."}}`.
  Internal details and stack traces are never returned.
- Authentication: `Authorization: Bearer <JWT>` (added in Milestone 9; until then the API is
  bound to the local machine only).

## Planned endpoints

| Area | Endpoint | Purpose | Stage |
| --- | --- | --- | --- |
| Health | `GET /health` | Liveness and dependency status | MVP |
| Alerts | `GET /alerts`, `GET /alerts/{id}` | List and inspect alerts with evidence | MVP |
| Events | `GET /events` | Search trading events | M4 |
| Accounts | `GET /accounts`, `GET /accounts/{id}/activity` | Account data | M4 |
| Instruments | `GET /instruments`, `GET /instruments/{id}/timeline` | Instrument history | M4 |
| Rules | `GET /rules`, `PUT /rules/{id}` | View and version rule configuration | M5 |
| Risk | `GET /alerts/{id}/risk` | Score breakdown | M5 |
| Cases | `GET, POST /cases`, `PATCH /cases/{id}`, `POST /cases/{id}/notes` | Case workflow | M7 |
| Data quality | `GET /data-quality/summary`, `GET /data-quality/dead-letters` | Pipeline health | M7 |
| Assistant | `POST /assistant/query` | Grounded investigation questions | M8 |
| Auth | `POST /auth/login`, `POST /auth/refresh`, `POST /auth/logout` | Sessions | M9 |
| Admin | `GET, POST /users`, `GET /audit-log` | Administration | M9 |

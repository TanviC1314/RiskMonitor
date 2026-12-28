# Security

Status: **authentication and authorisation are not implemented**, so the project must only be run
locally. Service ports are bound to `127.0.0.1`, and the API refuses to listen on any address
other than loopback.

## In place

- Strict schema validation of every ingested record.
- API parameters validated against the same rules as stored identifiers; cursors are parsed
  strictly.
- Parameterised queries only.
- Errors carry no submitted values, SQL or stack traces; SQL parameters are kept out of logs.
- The API is read-only.
- The dashboard renders all data as text and reaches the API through a same-origin proxy, so the
  API allows no cross-origin access. Its dev server listens on loopback only.

## Roles

| Action | Administrator | Compliance Analyst | Senior Investigator | Read-only Auditor |
| --- | --- | --- | --- | --- |
| View alerts and events | No | Yes | Yes | Yes |
| Add notes, open and escalate cases | No | Yes | Yes | No |
| Resolve or close cases | No | No | Yes | No |
| Change rule configuration | Yes | No | No | No |
| Manage users and roles | Yes | No | No | No |
| View audit log | Yes | No | No | Yes |

Administrators deliberately cannot decide cases (separation of duties).

## Planned controls

- Short-lived JWT access tokens with rotating refresh tokens; passwords hashed with Argon2.
- Authorisation enforced in the API service layer, which MCP tools also use.
- Masking of sensitive identifiers by role.
- Pydantic input validation, parameterised queries, rate limiting.
- Append-only audit log, including every AI tool invocation.
- Separate least-privilege database roles for migrations and the application.

## Secrets

Configuration comes from environment variables. `.env` is ignored by Git; `.env.example` holds
placeholders only. Never commit keys, passwords or tokens.

## Reporting a problem

This is a portfolio project with no production deployment. Please open a GitHub issue, without
including any secret or personal data.

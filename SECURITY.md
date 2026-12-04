# Security

Status: **planned controls.** Authentication and authorisation are not implemented yet, so the
project must only be run locally. Service ports are bound to `127.0.0.1`.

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

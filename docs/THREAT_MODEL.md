# Threat model

Status: **initial draft** based on the proposed design. Schema validation, source lineage,
pagination limits and the input handling listed in [SECURITY.md](../SECURITY.md) are implemented;
authentication, authorisation, audit, masking and rate limiting are not.

## Assets

Trading events, account relationships, alerts, case records, audit log, rule configuration,
credentials.

## Trust boundaries

Browser to API; producers to Kafka; services to PostgreSQL; assistant to LLM provider; retrieved
documents and event text to the LLM prompt.

## Threats

| Threat | Example | Planned mitigation |
| --- | --- | --- |
| Spoofed identity | Stolen or forged token | Signed short-lived tokens, rotation, rate-limited login |
| Tampering | Injected or altered events | Restricted Kafka access, schema validation, source lineage |
| Tampering | Weakening a rule threshold to hide activity | Admin-only, versioned rules, audited changes |
| Repudiation | Denying a case decision | Append-only audit log with user and reason |
| Information disclosure | Analyst reaches data outside their role | Server-side authorisation, masking |
| Denial of service | Event flood or expensive queries | Kafka buffering, pagination limits, rate limits |
| Elevation of privilege | Assistant used to call a tool the user cannot | Tools run with the user's permissions; argument validation |
| Prompt injection | Instructions hidden in a headline or case note | Treat retrieved text as data; read-only tools; cited IDs checked against results |
| Fabricated evidence | LLM invents an event | Verify every cited ID; refuse when evidence is missing |
| Data leaving the system | Evidence sent to an external LLM | Synthetic data only; send the minimum; log what is sent |

## Out of scope

Host hardening, network security of a real deployment, and insider access to infrastructure.
Local Kafka runs without TLS or authentication and must not be exposed to a network.

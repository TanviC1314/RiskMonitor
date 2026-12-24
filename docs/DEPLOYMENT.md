# Deployment

Only local infrastructure exists so far; there are no application containers yet.

## Prerequisites

- Docker Desktop with Docker Compose v2 or later
- Python 3.11 and Node.js 22 (needed once application code arrives)

## Start the infrastructure

```powershell
Copy-Item .env.example .env
```

Edit `.env` and set a local password, then:

```powershell
docker compose up -d
```

| Service | Address |
| --- | --- |
| PostgreSQL | `127.0.0.1:5432` (change `POSTGRES_PORT` if taken) |
| Kafka | `127.0.0.1:9092` |

Use `127.0.0.1` rather than `localhost` for Kafka: the port is bound to IPv4 only, and resolving
`localhost` to IPv6 first made every new client several seconds slower. The Python services read
`KAFKA_BOOTSTRAP_SERVERS` from the environment and default to `127.0.0.1:9092`.

`kafka-init` creates the topics and exits. Check with:

```powershell
docker compose logs kafka-init
```

Stop with `docker compose down`. Adding `-v` also deletes the stored data.

## Verification status

| Item | Status |
| --- | --- |
| Compose file syntax (`docker compose config`) | Passed |
| PostgreSQL service: health check and query | Passed |
| Topic script shell syntax (`bash -n`) | Passed |
| Kafka service health check | Passed |
| Seven topics created with the designed partitions and retention | Passed |
| Running topic creation a second time | Passed |
| Produce and consume one record inside the container | Passed |
| Metadata request from the Windows host to `localhost:9092` | Passed |
| Topics and records survive `docker compose down` and `up` | Passed |
| Producing and consuming from a host application | Passed (integration tests and an end-to-end run) |

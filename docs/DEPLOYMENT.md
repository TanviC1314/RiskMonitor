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
| Kafka | `localhost:9092` |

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
| Kafka service and topic creation | **Not yet run** |

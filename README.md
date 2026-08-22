# WA Clone — Backend Engineering Bootcamp

Microservices-based WhatsApp clone backend (Go + Docker). This project
focuses purely on the **backend/API** side — tested via Postman/k6/curl
per the bootcamp brief, not an app with a UI.

📄 Detailed explanation of the architecture, how each feature works, and
the reasoning behind design decisions is in
**`PENJELASAN_KODE_DAN_FITUR.docx`**. This document is just a quick start.

---

## Tech Stack

Go 1.25 · Gin · GORM · PostgreSQL 15 · Redis 7 · RabbitMQ 3 · JWT · Zap
(logging) · Prometheus + Grafana (monitoring) · Docker Compose

## Folder Structure

```
wa-clone/
├── docker-compose.yaml       # orchestrates all services + infra
├── .env                      # secrets (JWT_SECRET, ENCRYPTION_KEY) - DO NOT commit to git
├── prometheus.yml            # Prometheus scrape target config
├── init-db/init.sql          # creates 3 separate databases on postgres's first boot
├── user-service/             # registration, login, profile, presence  (:8081)
├── chat-service/             # 1:1 & group chat, WebSocket             (:8082)
├── media-service/            # file upload/download + mock encryption  (:8083)
└── tests/
    ├── Screenshots result
        ├── .... .png
    ├── TESTPLAN.md
    ├── WA_Clone_Full_Test_Suite.postman_collection.json
    ├── fifo_and_gdpr_test.sh / .ps1
    └── k6_latency_reliability_test.js
```

## How to Run

### Prerequisites

- Docker & Docker Compose
- (Optional, for testing) Postman, k6, `jq`/PowerShell

### Steps

```bash
cd wa-clone

# 1. set up the .env file
cp .env.example .env
# edit .env, fill in JWT_SECRET & ENCRYPTION_KEY with random values

# 2. build & run all services
docker compose up --build -d

# 3. check all containers are running
docker ps

# 4. check health of each service
curl http://localhost:8081/healthz
curl http://localhost:8082/healthz
curl http://localhost:8083/healthz
```

If all of them return `{"status":"ok"}`, the stack is ready to use.

## Environment Variables

| Variable                                         | Must match across all services?                     | Notes                                                                                                    |
| ------------------------------------------------ | --------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `JWT_SECRET`                                     | **Yes**, in user-service/chat-service/media-service | Tokens from `user-service` are re-validated in other services — if it differs, every request returns 401 |
| `ENCRYPTION_KEY`                                 | No, only in media-service                           | Must be **exactly 32 characters** (AES-256)                                                              |
| `DB_*`, `REDIS_ADDR`, `RABBITMQ_URL`, `BASE_URL` | —                                                   | Already set automatically via `docker-compose.yaml`                                                      |
| `ENV`                                            | —                                                   | `production` → minimal JSON logs; otherwise → more verbose                                               |

## API Documentation

Import `tests/WA_Clone_Full_Test_Suite.postman_collection.json` into
Postman to see example requests/responses for all endpoints, including
failure scenarios (401/404/409).

## Testing

See [`tests/TEST_PLAN.md`](tests/TEST_PLAN.md) for how to run the
Postman collection, FIFO/GDPR tests, and the k6 load test.

## Monitoring

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (login `admin`/`admin` or as set in `.env`)

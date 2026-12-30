# Payments API Gateway

A payments API gateway for merchant charges, refunds, and transfers.

- **Go gateway (data plane)** authenticates merchant API keys, applies request-rate and spend limits, enforces idempotency, runs fraud checks, and forwards allowed requests.
- **Go payments backend** posts charges, refunds, and transfers to a double-entry Postgres ledger and delivers HMAC-signed webhooks with retries.
- **Node.js + TypeScript control plane** is a versioned REST API for merchants, API keys, limits, alerts, and usage.
- **Redis** stores rate-limit state, spend windows, fraud counters, API key hashes, and idempotency cache entries.
- **Postgres** is the source of truth for merchants, the ledger, idempotency records, alerts, and webhook deliveries.

The project is a payments API gateway.

## Architecture

```mermaid
flowchart LR
  Merchant -->|API key + Idempotency-Key| Gateway[Go payments gateway]
  Admin -->|X-Admin-Key| Control[Control plane REST API]
  Control -->|merchants, keys, limits, alerts| Postgres[(Postgres)]
  Control -->|keys, limits, pub/sub| Redis[(Redis)]
  Gateway -->|limits, fraud, idempotency cache| Redis
  Gateway -->|idempotency records, alerts| Postgres
  Gateway -->|internal token| Payments[Payments backend]
  Payments -->|double-entry ledger, webhooks| Postgres
  Payments -->|HMAC webhooks| MerchantHook[Merchant webhook URL]
  Gateway -->|fraud alerts| MerchantHook
```

Request path for `POST /v1/charges`:

1. The client sends `X-API-Key` or `Authorization: Bearer <key>` and an `Idempotency-Key`.
2. The gateway hashes the key with SHA-256 and loads the merchant limits from Redis.
3. A Redis Lua script applies the merchant request-rate limit.
4. The gateway claims the idempotency key in Postgres. A duplicate with the same payload returns the original response. The same key with a different payload returns `409`.
5. A second Lua script checks the merchant spend cap and charge velocity for the current window.
6. Fraud rules score the amount against the merchant history, count charges in the last minute, and count distinct cards from the same IP or device.
7. Allowed charges are forwarded to the payments backend, which writes balanced ledger entries in integer cents.

The control plane never sits on the payment path. It writes Postgres, hydrates Redis, and publishes `pay:policy-updates` so gateways drop stale cache entries.

## Design decisions

### Idempotency

Payment clients retry. The gateway treats `Idempotency-Key` as required on `POST /v1/charges`, `POST /v1/refunds`, and `POST /v1/transfers`.

- The request hash covers method, path, and body.
- Postgres is the source of truth. Redis caches the completed response for the TTL.
- Concurrent retries wait for the first request to finish, then replay that response.
- Reusing a key with a different payload returns `409`.
- The payments backend also unique-keys charges, refunds, and transfers by merchant and idempotency key, so a gateway crash after a successful ledger write still cannot create a second charge.

Idempotency records expire after 24 hours by default.

### Ledger correctness

The ledger uses double-entry posts. Debits are positive and credits are negative. Every ledger transaction must sum to zero; a deferred Postgres constraint trigger rejects an unbalanced commit.

Amounts are `BIGINT` cents. The payments backend never stores floating-point money.

A charge debits `card_clearing` and credits the merchant `merchant_payable` account. A refund reverses that. A transfer debits the source merchant and credits the destination merchant.

Transfers and refunds lock the merchant payable account with `SELECT ... FOR UPDATE` before checking the balance. Concurrent transfers cannot overdraw the source account. A concurrency test funds a merchant with 1000 cents and fires twenty 200-cent transfers; exactly five succeed and the source balance ends at 0.

### Rate limits and spend limits

Each merchant has:

- a request-rate policy, token bucket or sliding window, implemented as Redis Lua
- a spend cap in cents per window
- a charge velocity cap per window

Spend and velocity updates run in one Lua script so two gateway replicas cannot both slip past the cap.

### Fraud rules

The gateway scores each charge with three simple rules:

- **Amount z-score.** After a merchant has enough history, a charge far above the rolling mean is flagged or blocked.
- **Velocity spike.** Too many charges in 60 seconds is flagged or blocked.
- **Card diversity.** Many distinct card fingerprints from one IP or `X-Device-Id` in a 10-minute window is flagged or blocked.

A flag still forwards the charge and writes an alert. A block returns `403`. Alerts are stored in Postgres, listed by `GET /v1/alerts`, counted in Prometheus, and posted to the merchant webhook URL when one is configured.

### Webhooks

The payments backend writes a webhook delivery row in the same transaction as the ledger post. A worker signs the payload with HMAC-SHA256 (`X-Payments-Signature: t=<unix>,v1=<hex>`) and retries failed deliveries with backoff.

## Run locally with Docker Compose

Requirements: Docker Compose.

```bash
docker compose up --build
```

Demo defaults (local only):

| Service | URL |
| --- | --- |
| Gateway | http://localhost:8080 |
| Payments backend | http://localhost:8081 |
| Control plane REST API | http://localhost:8090 |
| OpenAPI spec | http://localhost:8090/openapi.yaml |
| Prometheus | http://localhost:9090 |

```bash
# create a charge
curl -i http://localhost:8080/v1/charges \
  -H "X-API-Key: demo-api-key" \
  -H "Idempotency-Key: demo-charge-1" \
  -H "Content-Type: application/json" \
  -d '{"amount_cents":1999,"currency":"USD","card_fingerprint":"fp_demo","description":"order 123"}'

# replay the same key
curl -i http://localhost:8080/v1/charges \
  -H "X-API-Key: demo-api-key" \
  -H "Idempotency-Key: demo-charge-1" \
  -H "Content-Type: application/json" \
  -d '{"amount_cents":1999,"currency":"USD","card_fingerprint":"fp_demo","description":"order 123"}'

# merchant balance
curl http://localhost:8080/v1/balance -H "X-API-Key: demo-api-key"

# list merchants
curl http://localhost:8090/v1/merchants -H "X-Admin-Key: local-admin-key"
```

Override the demo credentials with `ADMIN_API_KEY`, `DEMO_API_KEY`, and `PAYMENTS_INTERNAL_TOKEN`. Do not reuse these values outside local compose.

Useful Make targets:

```bash
make up
make down
make kind-up
make kind-smoke
make kind-down
make test
make lint
make bench
```

## Run on Kubernetes

Requirements: Docker, [kind](https://kind.sigs.k8s.io/), and `kubectl`.

```bash
make kind-up
make kind-smoke
```

`make kind-up` creates a kind cluster, builds the gateway, control plane, and payments images, loads them into the cluster, applies `k8s/overlays/local`, and waits for rollouts. The local overlay publishes:

| Service | URL |
| --- | --- |
| Gateway | http://localhost:8080 |
| Control plane REST API | http://localhost:8090 |

Manifests live under `k8s/`:

- `k8s/base` — Namespace, Deployments, Services, ConfigMap, Secret, probes, resource requests/limits, and a gateway HorizontalPodAutoscaler
- `k8s/overlays/local` — kind-friendly NodePorts and local image tags

The gateway HPA scales on CPU between 2 and 6 replicas. kind does not ship metrics-server, so the HPA object is created even if scaling stays idle until metrics are installed.

## Control plane REST API

The control plane is a resource-oriented REST API under `/v1`. Successful responses wrap payloads in `data`. List endpoints are paginated with `limit` and an opaque `cursor`. Errors always look like:

```json
{
  "error": {
    "code": "not_found",
    "message": "merchant not found"
  }
}
```

Auth: `X-Admin-Key: <admin key>` or `Authorization: Bearer <admin key>`.

The OpenAPI document is checked in at [`control-plane/openapi.yaml`](control-plane/openapi.yaml) and served at `GET /openapi.yaml`.

Main routes:

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/merchants` | Create a merchant, default limits, and webhook secret |
| `GET` | `/v1/merchants` | List merchants |
| `PUT` | `/v1/limits/{merchantId}` | Replace request, spend, velocity, and fraud limits |
| `POST` | `/v1/merchants/{merchantId}/api-keys` | Create an API key; the secret is returned once |
| `GET` | `/v1/merchants/{merchantId}/usage` | Live request and spend counters |
| `GET` | `/v1/alerts` | List fraud alerts |

## Gateway endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/healthz` | Liveness |
| `GET` | `/readyz` | Redis and Postgres readiness |
| `GET` | `/metrics` | Prometheus metrics |
| `POST` | `/v1/charges` | Create a charge |
| `GET` | `/v1/charges/{id}` | Fetch a charge |
| `POST` | `/v1/refunds` | Refund a charge |
| `POST` | `/v1/transfers` | Transfer funds to another merchant |
| `GET` | `/v1/balance` | Merchant payable balance in cents |

## Observability

The gateway exposes Prometheus metrics for request rate, latency, rate-limit rejects, spend-limit rejects, idempotent replays, idempotency conflicts, and fraud flags/blocks. The payments backend exposes charge, refund, transfer, and webhook counters.

Import [`grafana/payments-gateway.json`](grafana/payments-gateway.json) into Grafana. Compose also starts Prometheus on port 9090.

## Tests

Gateway tests need Redis and Postgres. Payments tests need Postgres. Control-plane tests need Postgres and Redis.

```bash
cd payments && DATABASE_URL=postgres://payments:payments@127.0.0.1:5432/payments_test go test ./... -race
cd gateway && REDIS_ADDR=localhost:6379 DATABASE_URL=postgres://payments:payments@127.0.0.1:5432/payments_test go test ./... -race
cd control-plane && DATABASE_URL=postgres://payments:payments@127.0.0.1:5432/payments_test npm test
```

GitHub Actions runs lint and tests, a compose smoke test that creates and replays a charge, and a kind deploy that checks idempotent replay and an over-limit `429`.

## Benchmarks

See [`BENCHMARKS.md`](BENCHMARKS.md) for measured throughput, latency, and concurrent idempotency results.

## Layout

```
gateway/          Go data plane: auth, limits, idempotency, fraud
payments/         Go payments backend, ledger, signed webhooks
control-plane/    TypeScript REST API, OpenAPI spec, SQL migrations
scripts/          Load-test and kind helpers
k8s/              Kustomize manifests for Kubernetes
grafana/          Grafana dashboard JSON
docker-compose.yml
```

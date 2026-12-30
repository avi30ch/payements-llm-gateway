# Benchmarks

These numbers were measured on 2026-12-30 against the local stack running as native processes on this machine: gateway, payments backend, control plane, Postgres 16, and Redis. They are a local baseline, not a production capacity claim.

The demo merchant limits were raised first so the run measured request handling rather than `429`s. Fraud thresholds were also raised so the charge run was not blocked by the load pattern.

Reproduce with `make bench` after the stack is up. The script needs `hey` and Go on `PATH`.

## Balance reads

`hey -n 4000 -c 40` against `GET /v1/balance`:

| Path | Throughput | p50 | p95 | p99 |
| --- | --- | --- | --- | --- |
| Payments backend directly | 1004 req/s | 35.8 ms | 73.9 ms | 101.5 ms |
| Through the gateway | 400 req/s | 85.5 ms | 206.9 ms | 309.7 ms |

All 4000 requests in each run returned HTTP 200.

The gateway path includes API key lookup, a Redis token-bucket check, JSON access logs, and the extra hop to the payments backend.

## Charge writes

800 `POST /v1/charges` requests, 20 concurrent clients, each with a unique `Idempotency-Key`:

| Metric | Value |
| --- | --- |
| Successes | 800 / 800 |
| Throughput | 182 req/s |
| p50 | 106.9 ms |
| p95 | 170.9 ms |
| p99 | 199.2 ms |

Each charge authenticates the merchant, checks request-rate and spend limits, runs the fraud rules, writes an idempotency record, and posts a double-entry ledger transaction in Postgres.

## Idempotency under concurrent retries

50 concurrent `POST /v1/charges` requests with the same `Idempotency-Key` and the same payload:

| Metric | Value |
| --- | --- |
| Successes | 50 / 50 |
| Unique charge IDs returned | 1 |
| p95 | 348.1 ms |
| p99 | 391.4 ms |

Every client received the same charge ID. The payments ledger stored one charge for that key.

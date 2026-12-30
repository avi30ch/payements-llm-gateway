#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
CONTROL_URL="${CONTROL_URL:-http://localhost:8090}"
ADMIN_API_KEY="${ADMIN_API_KEY:-local-admin-key}"
DEMO_API_KEY="${DEMO_API_KEY:-demo-api-key}"

echo "waiting for gateway and control plane..."
for i in $(seq 1 60); do
  if curl -fsS "${GATEWAY_URL}/readyz" >/dev/null 2>&1 && curl -fsS "${CONTROL_URL}/readyz" >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "timed out waiting for readiness" >&2
    exit 1
  fi
  sleep 2
done

echo "creating a charge through the gateway"
body=$(curl -fsS "${GATEWAY_URL}/v1/charges" \
  -H "X-API-Key: ${DEMO_API_KEY}" \
  -H "Idempotency-Key: k8s-smoke-charge-1" \
  -H "Content-Type: application/json" \
  -d '{"amount_cents":1250,"currency":"USD","card_fingerprint":"fp_smoke","description":"kind smoke"}')
echo "$body"
echo "$body" | grep -q '"status":"succeeded"'

echo "replaying the same Idempotency-Key"
replay=$(curl -fsS -D /tmp/k8s-smoke-replay.hdr "${GATEWAY_URL}/v1/charges" \
  -H "X-API-Key: ${DEMO_API_KEY}" \
  -H "Idempotency-Key: k8s-smoke-charge-1" \
  -H "Content-Type: application/json" \
  -d '{"amount_cents":1250,"currency":"USD","card_fingerprint":"fp_smoke","description":"kind smoke"}')
echo "$replay"
grep -qi 'Idempotent-Replayed: true' /tmp/k8s-smoke-replay.hdr

echo "listing merchants from the control plane"
merchants=$(curl -fsS "${CONTROL_URL}/v1/merchants" -H "X-Admin-Key: ${ADMIN_API_KEY}")
echo "$merchants"
echo "$merchants" | grep -q '"name":"demo"'

merchant_id=$(echo "$merchants" | python3 -c 'import json,sys; print(next(t["id"] for t in json.load(sys.stdin)["data"] if t["name"]=="demo"))')

echo "lowering the demo merchant request limit"
curl -fsS -X PUT "${CONTROL_URL}/v1/limits/${merchant_id}" \
  -H "X-Admin-Key: ${ADMIN_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"algorithm":"token_bucket","limit":1,"window_seconds":60,"burst":1,"refill_rate":0.01,"spend_limit_cents":50000000,"spend_window_seconds":3600,"velocity_limit":200,"velocity_window_seconds":60}' >/dev/null

sleep 2

curl -sS -o /tmp/k8s-smoke-first.json -w "%{http_code}" "${GATEWAY_URL}/v1/balance" -H "X-API-Key: ${DEMO_API_KEY}" >/tmp/k8s-smoke-first.code
echo
limited_code=$(curl -sS -o /tmp/k8s-smoke-429.json -w "%{http_code}" "${GATEWAY_URL}/v1/balance" -H "X-API-Key: ${DEMO_API_KEY}")
echo "over-limit status: ${limited_code}"
cat /tmp/k8s-smoke-429.json
echo
if [[ "$limited_code" != "429" ]]; then
  echo "expected HTTP 429 after exceeding the merchant limit" >&2
  exit 1
fi

echo "kubernetes smoke test passed"

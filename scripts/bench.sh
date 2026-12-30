#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
PAYMENTS_URL="${PAYMENTS_URL:-http://localhost:8081}"
CONTROL_URL="${CONTROL_URL:-http://localhost:8090}"
ADMIN_API_KEY="${ADMIN_API_KEY:-local-admin-key}"
DEMO_API_KEY="${DEMO_API_KEY:-demo-api-key}"
INTERNAL_TOKEN="${PAYMENTS_INTERNAL_TOKEN:-local-internal-token}"
OUT_DIR="${OUT_DIR:-/tmp/pay-bench}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$OUT_DIR"

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required tool: $1" >&2
    exit 1
  }
}

need curl
need python3
need hey

echo "Raising demo merchant limits so the load test measures gateway overhead, not 429s..."
MERCHANT_ID=$(curl -fsS "$CONTROL_URL/v1/merchants" -H "X-Admin-Key: $ADMIN_API_KEY" | python3 -c 'import json,sys; ts=json.load(sys.stdin)["data"]; print(next(t["id"] for t in ts if t["name"]=="demo"))')

curl -fsS -X PUT "$CONTROL_URL/v1/limits/$MERCHANT_ID" \
  -H "X-Admin-Key: $ADMIN_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"algorithm":"token_bucket","limit":1000000,"window_seconds":60,"burst":1000000,"refill_rate":100000,"spend_limit_cents":9000000000,"spend_window_seconds":3600,"velocity_limit":1000000,"velocity_window_seconds":60,"fraud_flag_zscore":99,"fraud_block_zscore":100,"fraud_card_flag":100000,"fraud_card_block":200000,"fraud_velocity_flag":100000,"fraud_velocity_block":200000}' >/dev/null

sleep 1

echo
echo "== baseline: payments backend balance directly (hey) =="
hey -n 4000 -c 40 -m GET \
  -H "X-Internal-Token: $INTERNAL_TOKEN" \
  -H "X-Merchant-Id: $MERCHANT_ID" \
  "$PAYMENTS_URL/v1/balance" | tee "$OUT_DIR/payments-balance-hey.txt"

echo
echo "== gateway balance path (hey) =="
hey -n 4000 -c 40 -m GET -H "X-API-Key: $DEMO_API_KEY" "$GATEWAY_URL/v1/balance" | tee "$OUT_DIR/gateway-balance-hey.txt"

echo
echo "== gateway charge path with unique Idempotency-Key values =="
need go
GATEWAY_URL="$GATEWAY_URL" DEMO_API_KEY="$DEMO_API_KEY" go run "$ROOT/scripts/charge-load.go" | tee "$OUT_DIR/gateway-charges.json"

echo
echo "== concurrent idempotent retries =="
python3 - "$GATEWAY_URL" "$DEMO_API_KEY" "$OUT_DIR" <<'PY'
import json, sys, threading, urllib.request, time
gateway, api_key, out_dir = sys.argv[1], sys.argv[2], sys.argv[3]
key = "bench-concurrent-idemp-" + str(time.time_ns())
body = json.dumps({"amount_cents": 250, "currency": "USD", "card_fingerprint": "fp_idemp_bench"}).encode()
results = []
lock = threading.Lock()

def worker():
    req = urllib.request.Request(
        gateway + "/v1/charges",
        data=body,
        method="POST",
        headers={
            "X-API-Key": api_key,
            "Idempotency-Key": key,
            "Content-Type": "application/json",
        },
    )
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode())
            status = resp.status
    except Exception as exc:
        payload = {"error": str(exc)}
        status = 0
    elapsed = (time.perf_counter() - start) * 1000
    with lock:
        results.append({"status": status, "ms": elapsed, "id": payload.get("data", {}).get("id")})

threads = [threading.Thread(target=worker) for _ in range(50)]
for t in threads:
    t.start()
for t in threads:
    t.join()

ids = {r["id"] for r in results if r["id"]}
ok = [r for r in results if r["status"] in (200, 201)]
summary = {
    "requests": len(results),
    "successes": len(ok),
    "unique_charge_ids": len(ids),
    "charge_ids": sorted(ids),
    "p95_ms": sorted(r["ms"] for r in results)[int(0.95 * (len(results) - 1))],
    "p99_ms": sorted(r["ms"] for r in results)[int(0.99 * (len(results) - 1))],
}
print(json.dumps(summary, indent=2))
with open(out_dir + "/idempotency-concurrent.json", "w") as f:
    json.dump(summary, f, indent=2)
if summary["unique_charge_ids"] != 1 or summary["successes"] != 50:
    raise SystemExit("idempotency concurrency check failed")
PY

echo
echo "Raw results written to $OUT_DIR"

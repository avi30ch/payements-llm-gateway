package idempotency_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/avi30ch/payements-llm-gateway/gateway/internal/auth"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/fraud"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/idempotency"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/metrics"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/policy"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/proxy"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/ratelimit"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/server"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/spend"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"log/slog"
)

func TestConcurrentDuplicateChargesReplayOnce(t *testing.T) {
	rdb, pool := testDeps(t)
	ctx := context.Background()

	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"data":{"id":"chg_once","amount_cents":1500}}`))
	}))
	defer upstream.Close()

	rawKey := "concurrency-key"
	merchantID := uuid.NewString()
	mustSetJSON(t, rdb, "pay:apikey:"+auth.HashKey(rawKey), policy.APIKeyRecord{
		MerchantID: merchantID,
		KeyID:      "key-1",
		Status:     "active",
	})
	mustSetJSON(t, rdb, "pay:merchant:"+merchantID+":policy", policy.MerchantPolicy{
		MerchantID:            merchantID,
		Algorithm:             ratelimit.AlgorithmTokenBucket,
		Limit:                 1000,
		WindowSeconds:         60,
		Burst:                 1000,
		RefillRate:            1000,
		SpendLimitCents:       1_000_000,
		SpendWindowSeconds:    3600,
		VelocityLimit:         1000,
		VelocityWindowSeconds: 60,
		FraudFlagZScore:       99,
		FraudBlockZScore:      100,
		FraudCardFlag:         100,
		FraudCardBlock:        200,
		FraudVelocityFlag:     1000,
		FraudVelocityBlock:    2000,
		UpstreamURL:           upstream.URL,
		Enabled:               true,
	})

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := server.New(
		log,
		policy.NewStore(rdb, time.Second),
		ratelimit.New(rdb),
		spend.New(rdb),
		idempotency.New(pool, rdb, time.Hour),
		fraud.New(rdb),
		proxy.New(2*time.Second, "internal"),
		metrics.New(),
		rdb,
		pool,
		upstream.URL,
	)
	gw := httptest.NewServer(srv.Handler())
	defer gw.Close()

	body := []byte(`{"amount_cents":1500,"currency":"USD","card_fingerprint":"fp_conc"}`)
	const n = 40
	var wg sync.WaitGroup
	statuses := make([]int, n)
	payloads := make([][]byte, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/charges", bytes.NewReader(body))
			req.Header.Set("X-API-Key", rawKey)
			req.Header.Set("Idempotency-Key", "dup-charge-1")
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("request failed: %v", err)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			statuses[i] = resp.StatusCode
			payloads[i] = b
		}(i)
	}
	wg.Wait()

	if hits.Load() != 1 {
		t.Fatalf("upstream hits = %d, want 1", hits.Load())
	}
	var first []byte
	for i := 0; i < n; i++ {
		if statuses[i] != http.StatusCreated && statuses[i] != http.StatusOK {
			t.Fatalf("request %d status %d body %s", i, statuses[i], payloads[i])
		}
		if first == nil {
			first = payloads[i]
			continue
		}
		if !bytes.Equal(bytes.TrimSpace(first), bytes.TrimSpace(payloads[i])) {
			t.Fatalf("response mismatch: %s vs %s", first, payloads[i])
		}
	}

	var chargeCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM idempotency_keys WHERE merchant_id = $1`, merchantID).Scan(&chargeCount); err != nil {
		t.Fatal(err)
	}
	if chargeCount != 1 {
		t.Fatalf("idempotency rows = %d, want 1", chargeCount)
	}
}

func TestIdempotencyKeyConflictOnDifferentPayload(t *testing.T) {
	rdb, pool := testDeps(t)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"data":{"id":"chg_1"}}`))
	}))
	defer upstream.Close()

	rawKey := "conflict-key"
	merchantID := uuid.NewString()
	mustSetJSON(t, rdb, "pay:apikey:"+auth.HashKey(rawKey), policy.APIKeyRecord{MerchantID: merchantID, KeyID: "k", Status: "active"})
	mustSetJSON(t, rdb, "pay:merchant:"+merchantID+":policy", policy.MerchantPolicy{
		MerchantID: merchantID, Algorithm: ratelimit.AlgorithmTokenBucket, Limit: 100, WindowSeconds: 60,
		Burst: 100, RefillRate: 100, SpendLimitCents: 1_000_000, SpendWindowSeconds: 3600,
		VelocityLimit: 100, VelocityWindowSeconds: 60, FraudFlagZScore: 99, FraudBlockZScore: 100,
		FraudCardFlag: 100, FraudCardBlock: 200, FraudVelocityFlag: 1000, FraudVelocityBlock: 2000,
		UpstreamURL: upstream.URL, Enabled: true,
	})

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := server.New(log, policy.NewStore(rdb, time.Second), ratelimit.New(rdb), spend.New(rdb),
		idempotency.New(pool, rdb, time.Hour), fraud.New(rdb), proxy.New(2*time.Second, "internal"),
		metrics.New(), rdb, pool, upstream.URL)
	gw := httptest.NewServer(srv.Handler())
	defer gw.Close()

	do := func(amount int) *http.Response {
		body, _ := json.Marshal(map[string]any{"amount_cents": amount, "currency": "USD", "card_fingerprint": "fp"})
		req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/charges", bytes.NewReader(body))
		req.Header.Set("X-API-Key", rawKey)
		req.Header.Set("Idempotency-Key", "same")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := do(1000)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("first status %d", resp.StatusCode)
	}
	resp = do(2000)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409, got %d", resp.StatusCode)
	}
}

func testDeps(t *testing.T) (*redis.Client, *pgxpool.Pool) {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not available: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://payments:payments@127.0.0.1:5432/payments_test"
	}
	pool, err := pgxpool.New(context.Background(), dbURL)
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		t.Skipf("postgres not available: %v", err)
	}
	t.Cleanup(pool.Close)

	sqlBytes, err := os.ReadFile("../../migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), string(sqlBytes)); err != nil {
		t.Fatal(err)
	}
	return rdb, pool
}

func mustSetJSON(t *testing.T, rdb *redis.Client, key string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(context.Background(), key, b, 0).Err(); err != nil {
		t.Fatal(err)
	}
}

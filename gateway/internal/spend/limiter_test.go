package spend

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestSpendLimitRejectsOverCap(t *testing.T) {
	rdb := testRedis(t)
	lim := New(rdb)
	merchant := uuid.NewString()
	ctx := context.Background()
	policy := Policy{SpendLimitCents: 1000, SpendWindowSeconds: 3600, VelocityLimit: 10, VelocityWindowSeconds: 60}

	d, err := lim.Allow(ctx, merchant, 700, policy)
	if err != nil {
		t.Fatal(err)
	}
	if !d.Allowed {
		t.Fatal("first spend should pass")
	}
	d, err = lim.Allow(ctx, merchant, 400, policy)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed || d.Reason != "spend_limit" {
		t.Fatalf("expected spend_limit, got %+v", d)
	}
}

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not available: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

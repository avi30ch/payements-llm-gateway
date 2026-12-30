package fraud

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestAmountZScoreFlagsOutlier(t *testing.T) {
	rdb := testRedis(t)
	d := New(rdb)
	merchant := uuid.NewString()
	ctx := context.Background()
	t.Cleanup(func() {
		_ = rdb.Del(ctx, "pay:fraud:amt:"+merchant).Err()
	})

	policy := Policy{FlagZScore: 3, BlockZScore: 6, CardFlag: 50, CardBlock: 80, VelocityFlag: 100, VelocityBlock: 200}
	for i := 0; i < 12; i++ {
		if _, err := d.Evaluate(ctx, merchant, "1.1.1.1", "", "card-a", 1000+int64(i), policy); err != nil {
			t.Fatal(err)
		}
	}
	res, err := d.Evaluate(ctx, merchant, "1.1.1.1", "", "card-a", 50000, policy)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Flagged && !res.Blocked {
		t.Fatalf("expected outlier amount to flag or block, got %+v", res)
	}
}

func TestCardDiversityBlocks(t *testing.T) {
	rdb := testRedis(t)
	d := New(rdb)
	merchant := uuid.NewString()
	ctx := context.Background()
	policy := Policy{FlagZScore: 99, BlockZScore: 100, CardFlag: 3, CardBlock: 4, VelocityFlag: 100, VelocityBlock: 200}

	var last Result
	for i := 0; i < 4; i++ {
		res, err := d.Evaluate(ctx, merchant, "9.9.9.9", "device-1", "card-"+string(rune('a'+i)), 1200, policy)
		if err != nil {
			t.Fatal(err)
		}
		last = res
	}
	if !last.Blocked {
		t.Fatalf("expected card diversity block, got %+v", last)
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

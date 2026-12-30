package spend

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/spend_window.lua
var spendLua string

type Policy struct {
	SpendLimitCents       int64
	SpendWindowSeconds    int
	VelocityLimit         int
	VelocityWindowSeconds int
}

type Decision struct {
	Allowed      bool
	SpendUsed    int64
	VelocityUsed int64
	Reason       string
}

type Limiter struct {
	rdb    *redis.Client
	script *redis.Script
}

func New(rdb *redis.Client) *Limiter {
	return &Limiter{rdb: rdb, script: redis.NewScript(spendLua)}
}

func (l *Limiter) Allow(ctx context.Context, merchantID string, amountCents int64, p Policy) (Decision, error) {
	if amountCents <= 0 {
		return Decision{}, fmt.Errorf("amount_cents must be positive")
	}
	spendWindow := p.SpendWindowSeconds
	if spendWindow <= 0 {
		spendWindow = 3600
	}
	velocityWindow := p.VelocityWindowSeconds
	if velocityWindow <= 0 {
		velocityWindow = 60
	}
	// Use the longer window TTL only as a fallback; each key gets its own window via separate calls if windows differ.
	windowMs := spendWindow * 1000
	if velocityWindow > spendWindow {
		windowMs = velocityWindow * 1000
	}

	now := time.Now().UTC()
	spendKey := fmt.Sprintf("pay:spend:%s:%d", merchantID, now.Unix()/int64(spendWindow))
	velKey := fmt.Sprintf("pay:vel:%s:%d", merchantID, now.Unix()/int64(velocityWindow))

	vals, err := l.script.Run(ctx, l.rdb, []string{spendKey, velKey}, amountCents, p.SpendLimitCents, p.VelocityLimit, windowMs).Int64Slice()
	if err != nil {
		return Decision{}, err
	}
	d := Decision{}
	if len(vals) >= 4 {
		d.Allowed = vals[0] == 1
		d.SpendUsed = vals[1]
		d.VelocityUsed = vals[2]
		switch vals[3] {
		case 1:
			d.Reason = "spend_limit"
		case 2:
			d.Reason = "velocity_limit"
		}
	}
	return d, nil
}

func (l *Limiter) Refund(ctx context.Context, merchantID string, amountCents int64, p Policy) {
	spendWindow := p.SpendWindowSeconds
	if spendWindow <= 0 {
		spendWindow = 3600
	}
	velocityWindow := p.VelocityWindowSeconds
	if velocityWindow <= 0 {
		velocityWindow = 60
	}
	now := time.Now().UTC()
	spendKey := fmt.Sprintf("pay:spend:%s:%d", merchantID, now.Unix()/int64(spendWindow))
	velKey := fmt.Sprintf("pay:vel:%s:%d", merchantID, now.Unix()/int64(velocityWindow))
	pipe := l.rdb.Pipeline()
	pipe.DecrBy(ctx, spendKey, amountCents)
	pipe.Decr(ctx, velKey)
	_, _ = pipe.Exec(ctx)
}

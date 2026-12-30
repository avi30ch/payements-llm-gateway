package ratelimit

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/redis/go-redis/v9"
)

const (
	AlgorithmTokenBucket   = "token_bucket"
	AlgorithmSlidingWindow = "sliding_window"
)

//go:embed scripts/token_bucket.lua
var tokenBucketLua string

//go:embed scripts/sliding_window.lua
var slidingWindowLua string

type Policy struct {
	Algorithm     string
	Limit         int
	WindowSeconds int
	Burst         int
	RefillRate    float64
}

type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	ResetUnix  int64
	RetryAfter int
}

type Limiter struct {
	rdb           *redis.Client
	tokenBucket   *redis.Script
	slidingWindow *redis.Script
}

func New(rdb *redis.Client) *Limiter {
	return &Limiter{
		rdb:           rdb,
		tokenBucket:   redis.NewScript(tokenBucketLua),
		slidingWindow: redis.NewScript(slidingWindowLua),
	}
}

func (l *Limiter) Allow(ctx context.Context, merchantID string, p Policy) (Decision, error) {
	switch p.Algorithm {
	case AlgorithmTokenBucket:
		return l.allowTokenBucket(ctx, merchantID, p)
	case AlgorithmSlidingWindow:
		return l.allowSlidingWindow(ctx, merchantID, p)
	default:
		return Decision{}, fmt.Errorf("unknown rate limit algorithm %q", p.Algorithm)
	}
}

func (l *Limiter) allowTokenBucket(ctx context.Context, merchantID string, p Policy) (Decision, error) {
	burst := p.Burst
	if burst <= 0 {
		burst = p.Limit
	}
	rate := p.RefillRate
	if rate <= 0 {
		if p.WindowSeconds > 0 && p.Limit > 0 {
			rate = float64(p.Limit) / float64(p.WindowSeconds)
		} else {
			rate = 1
		}
	}

	key := "pay:tb:" + merchantID
	vals, err := l.tokenBucket.Run(ctx, l.rdb, []string{key}, rate, burst, 1).Int64Slice()
	if err != nil {
		return Decision{}, err
	}
	return parseDecision(vals), nil
}

func (l *Limiter) allowSlidingWindow(ctx context.Context, merchantID string, p Policy) (Decision, error) {
	limit := p.Limit
	if limit <= 0 {
		limit = 1
	}
	windowSec := p.WindowSeconds
	if windowSec <= 0 {
		windowSec = 60
	}

	key := "pay:sw:" + merchantID
	vals, err := l.slidingWindow.Run(ctx, l.rdb, []string{key}, limit, windowSec*1000).Int64Slice()
	if err != nil {
		return Decision{}, err
	}
	return parseDecision(vals), nil
}

func parseDecision(vals []int64) Decision {
	d := Decision{}
	if len(vals) < 5 {
		return d
	}
	d.Allowed = vals[0] == 1
	d.Remaining = int(vals[1])
	d.RetryAfter = int(vals[2])
	d.ResetUnix = vals[3]
	d.Limit = int(vals[4])
	return d
}

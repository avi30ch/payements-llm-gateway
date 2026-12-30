package fraud

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

type Policy struct {
	FlagZScore    float64
	BlockZScore   float64
	CardFlag      int
	CardBlock     int
	VelocityFlag  int
	VelocityBlock int
}

type Signal struct {
	Rule   string  `json:"rule"`
	Action string  `json:"action"`
	Score  float64 `json:"score"`
	Detail string  `json:"detail"`
}

type Result struct {
	Blocked bool
	Flagged bool
	Signals []Signal
}

type Detector struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Detector {
	return &Detector{rdb: rdb}
}

func (d *Detector) Evaluate(ctx context.Context, merchantID, ip, device, card string, amountCents int64, p Policy) (Result, error) {
	if p.FlagZScore <= 0 {
		p.FlagZScore = 3
	}
	if p.BlockZScore <= 0 {
		p.BlockZScore = 4.5
	}
	if p.CardFlag <= 0 {
		p.CardFlag = 5
	}
	if p.CardBlock <= 0 {
		p.CardBlock = 8
	}
	if p.VelocityFlag <= 0 {
		p.VelocityFlag = 25
	}
	if p.VelocityBlock <= 0 {
		p.VelocityBlock = 40
	}

	var result Result

	z, samples, err := d.amountZScore(ctx, merchantID, amountCents)
	if err != nil {
		return Result{}, err
	}
	if samples >= 8 {
		if z >= p.BlockZScore {
			result.Signals = append(result.Signals, Signal{Rule: "amount_zscore", Action: "block", Score: z, Detail: fmt.Sprintf("amount z-score %.2f over %d samples", z, samples)})
		} else if z >= p.FlagZScore {
			result.Signals = append(result.Signals, Signal{Rule: "amount_zscore", Action: "flag", Score: z, Detail: fmt.Sprintf("amount z-score %.2f over %d samples", z, samples)})
		}
	}

	velocity, err := d.bumpVelocity(ctx, merchantID)
	if err != nil {
		return Result{}, err
	}
	if velocity >= int64(p.VelocityBlock) {
		result.Signals = append(result.Signals, Signal{Rule: "velocity_spike", Action: "block", Score: float64(velocity), Detail: fmt.Sprintf("%d charges in 60s", velocity)})
	} else if velocity >= int64(p.VelocityFlag) {
		result.Signals = append(result.Signals, Signal{Rule: "velocity_spike", Action: "flag", Score: float64(velocity), Detail: fmt.Sprintf("%d charges in 60s", velocity)})
	}

	cards, err := d.bumpCards(ctx, merchantID, ip, device, card)
	if err != nil {
		return Result{}, err
	}
	if cards >= int64(p.CardBlock) {
		result.Signals = append(result.Signals, Signal{Rule: "card_diversity", Action: "block", Score: float64(cards), Detail: fmt.Sprintf("%d distinct cards from ip/device", cards)})
	} else if cards >= int64(p.CardFlag) {
		result.Signals = append(result.Signals, Signal{Rule: "card_diversity", Action: "flag", Score: float64(cards), Detail: fmt.Sprintf("%d distinct cards from ip/device", cards)})
	}

	for _, s := range result.Signals {
		if s.Action == "block" {
			result.Blocked = true
		}
		if s.Action == "flag" {
			result.Flagged = true
		}
	}

	// Update rolling amount stats after scoring so the current charge does not hide itself.
	if err := d.observeAmount(ctx, merchantID, amountCents); err != nil {
		return Result{}, err
	}
	return result, nil
}

func (d *Detector) amountZScore(ctx context.Context, merchantID string, amountCents int64) (float64, int64, error) {
	key := "pay:fraud:amt:" + merchantID
	vals, err := d.rdb.HMGet(ctx, key, "n", "mean", "m2").Result()
	if err != nil {
		return 0, 0, err
	}
	n := parseFloat(vals[0])
	mean := parseFloat(vals[1])
	m2 := parseFloat(vals[2])
	if n < 2 {
		return 0, int64(n), nil
	}
	variance := m2 / (n - 1)
	if variance <= 0 {
		if float64(amountCents) == mean {
			return 0, int64(n), nil
		}
		return 99, int64(n), nil
	}
	z := (float64(amountCents) - mean) / math.Sqrt(variance)
	if z < 0 {
		z = 0
	}
	return z, int64(n), nil
}

func (d *Detector) observeAmount(ctx context.Context, merchantID string, amountCents int64) error {
	key := "pay:fraud:amt:" + merchantID
	vals, err := d.rdb.HMGet(ctx, key, "n", "mean", "m2").Result()
	if err != nil {
		return err
	}
	n := parseFloat(vals[0])
	mean := parseFloat(vals[1])
	m2 := parseFloat(vals[2])
	n++
	delta := float64(amountCents) - mean
	mean += delta / n
	delta2 := float64(amountCents) - mean
	m2 += delta * delta2
	return d.rdb.HSet(ctx, key, map[string]any{"n": n, "mean": mean, "m2": m2}).Err()
}

func (d *Detector) bumpVelocity(ctx context.Context, merchantID string) (int64, error) {
	window := time.Now().UTC().Unix() / 60
	key := fmt.Sprintf("pay:fraud:vel:%s:%d", merchantID, window)
	n, err := d.rdb.Incr(ctx, key).Result()
	if err != nil {
		return 0, err
	}
	if n == 1 {
		_ = d.rdb.Expire(ctx, key, 2*time.Minute).Err()
	}
	return n, nil
}

func (d *Detector) bumpCards(ctx context.Context, merchantID, ip, device, card string) (int64, error) {
	if card == "" {
		return 0, nil
	}
	identity := ip
	if device != "" {
		identity = device
	}
	if identity == "" {
		identity = "unknown"
	}
	window := time.Now().UTC().Unix() / 600
	key := fmt.Sprintf("pay:fraud:cards:%s:%s:%d", merchantID, identity, window)
	if err := d.rdb.SAdd(ctx, key, card).Err(); err != nil {
		return 0, err
	}
	_ = d.rdb.Expire(ctx, key, 20*time.Minute).Err()
	return d.rdb.SCard(ctx, key).Result()
}

func parseFloat(v any) float64 {
	if v == nil {
		return 0
	}
	switch t := v.(type) {
	case string:
		var f float64
		_, _ = fmt.Sscanf(t, "%f", &f)
		return f
	default:
		return 0
	}
}

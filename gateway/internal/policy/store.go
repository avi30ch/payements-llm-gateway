package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	apiKeyPrefix  = "pay:apikey:"
	policyPrefix  = "pay:merchant:"
	metricsPrefix = "pay:metrics:"
)

type APIKeyRecord struct {
	MerchantID string `json:"merchant_id"`
	KeyID      string `json:"key_id"`
	Status     string `json:"status"`
}

type MerchantPolicy struct {
	MerchantID            string  `json:"merchant_id"`
	Name                  string  `json:"name"`
	Algorithm             string  `json:"algorithm"`
	Limit                 int     `json:"limit"`
	WindowSeconds         int     `json:"window_seconds"`
	Burst                 int     `json:"burst"`
	RefillRate            float64 `json:"refill_rate"`
	SpendLimitCents       int64   `json:"spend_limit_cents"`
	SpendWindowSeconds    int     `json:"spend_window_seconds"`
	VelocityLimit         int     `json:"velocity_limit"`
	VelocityWindowSeconds int     `json:"velocity_window_seconds"`
	FraudFlagZScore       float64 `json:"fraud_flag_zscore"`
	FraudBlockZScore      float64 `json:"fraud_block_zscore"`
	FraudCardFlag         int     `json:"fraud_card_flag"`
	FraudCardBlock        int     `json:"fraud_card_block"`
	FraudVelocityFlag     int     `json:"fraud_velocity_flag"`
	FraudVelocityBlock    int     `json:"fraud_velocity_block"`
	WebhookURL            string  `json:"webhook_url"`
	WebhookSecret         string  `json:"webhook_secret"`
	UpstreamURL           string  `json:"upstream_url"`
	Enabled               bool    `json:"enabled"`
}

type cacheItem struct {
	expires time.Time
	key     *APIKeyRecord
	policy  *MerchantPolicy
}

type Store struct {
	rdb  *redis.Client
	ttl  time.Duration
	mu   sync.RWMutex
	keys map[string]cacheItem
	pols map[string]cacheItem
}

func NewStore(rdb *redis.Client, ttl time.Duration) *Store {
	return &Store{
		rdb:  rdb,
		ttl:  ttl,
		keys: make(map[string]cacheItem),
		pols: make(map[string]cacheItem),
	}
}

func (s *Store) LookupKey(ctx context.Context, hash string) (*APIKeyRecord, error) {
	if rec := s.cachedKey(hash); rec != nil {
		return rec, nil
	}

	raw, err := s.rdb.Get(ctx, apiKeyPrefix+hash).Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var rec APIKeyRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("decode api key: %w", err)
	}
	s.putKey(hash, rec)
	return &rec, nil
}

func (s *Store) LookupPolicy(ctx context.Context, merchantID string) (*MerchantPolicy, error) {
	if p := s.cachedPolicy(merchantID); p != nil {
		return p, nil
	}

	raw, err := s.rdb.Get(ctx, policyPrefix+merchantID+":policy").Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var p MerchantPolicy
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("decode policy: %w", err)
	}
	s.putPolicy(merchantID, p)
	return &p, nil
}

func (s *Store) RecordUsage(ctx context.Context, merchantID string, allowed bool, amountCents int64) {
	pipe := s.rdb.Pipeline()
	pipe.Incr(ctx, metricsPrefix+merchantID+":requests")
	if allowed {
		pipe.Incr(ctx, metricsPrefix+merchantID+":allowed")
		if amountCents > 0 {
			pipe.IncrBy(ctx, metricsPrefix+merchantID+":spend_cents", amountCents)
		}
	} else {
		pipe.Incr(ctx, metricsPrefix+merchantID+":limited")
	}
	_, _ = pipe.Exec(ctx)
}

func (s *Store) InvalidateMerchant(merchantID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pols, merchantID)
	s.keys = make(map[string]cacheItem)
}

func (s *Store) InvalidateAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = make(map[string]cacheItem)
	s.pols = make(map[string]cacheItem)
}

func (s *Store) cachedKey(hash string) *APIKeyRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.keys[hash]
	if !ok || time.Now().After(item.expires) || item.key == nil {
		return nil
	}
	cp := *item.key
	return &cp
}

func (s *Store) cachedPolicy(merchantID string) *MerchantPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.pols[merchantID]
	if !ok || time.Now().After(item.expires) || item.policy == nil {
		return nil
	}
	cp := *item.policy
	return &cp
}

func (s *Store) putKey(hash string, rec APIKeyRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys[hash] = cacheItem{expires: time.Now().Add(s.ttl), key: &rec}
}

func (s *Store) putPolicy(merchantID string, p MerchantPolicy) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pols[merchantID] = cacheItem{expires: time.Now().Add(s.ttl), policy: &p}
}

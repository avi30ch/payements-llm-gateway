package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

var (
	ErrConflict   = errors.New("idempotency key reused with a different payload")
	ErrInProgress = errors.New("idempotent request is still in progress")
)

type Record struct {
	MerchantID     uuid.UUID
	Key            string
	RequestHash    string
	Status         string
	ResponseStatus int
	ResponseBody   []byte
}

type Store struct {
	pool *pgxpool.Pool
	rdb  *redis.Client
	ttl  time.Duration
}

func New(pool *pgxpool.Pool, rdb *redis.Client, ttl time.Duration) *Store {
	return &Store{pool: pool, rdb: rdb, ttl: ttl}
}

func HashRequest(method, path string, body []byte) string {
	sum := sha256.Sum256(append([]byte(method+" "+path+"\n"), body...))
	return hex.EncodeToString(sum[:])
}

func redisKey(merchantID, key string) string {
	return "pay:idemp:" + merchantID + ":" + key
}

func lockKey(merchantID, key string) string {
	return "pay:idemp-lock:" + merchantID + ":" + key
}

type cached struct {
	RequestHash    string `json:"request_hash"`
	Status         string `json:"status"`
	ResponseStatus int    `json:"response_status"`
	ResponseBody   []byte `json:"response_body"`
}

// Begin claims an idempotency key. If a completed record exists for the same payload,
// it is returned with replay=true. A different payload returns ErrConflict.
func (s *Store) Begin(ctx context.Context, merchantID uuid.UUID, key, requestHash string) (rec Record, replay bool, err error) {
	if cachedRec, ok := s.readCache(ctx, merchantID.String(), key); ok {
		if cachedRec.RequestHash != requestHash {
			return Record{}, false, ErrConflict
		}
		if cachedRec.Status == "completed" {
			return Record{
				MerchantID:     merchantID,
				Key:            key,
				RequestHash:    requestHash,
				Status:         "completed",
				ResponseStatus: cachedRec.ResponseStatus,
				ResponseBody:   cachedRec.ResponseBody,
			}, true, nil
		}
	}

	expires := time.Now().Add(s.ttl)
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO idempotency_keys (merchant_id, idempotency_key, request_hash, status, expires_at)
		VALUES ($1, $2, $3, 'started', $4)
		ON CONFLICT (merchant_id, idempotency_key) DO NOTHING
	`, merchantID, key, requestHash, expires)
	if err != nil {
		return Record{}, false, err
	}
	if tag.RowsAffected() == 1 {
		_ = s.rdb.Set(ctx, lockKey(merchantID.String(), key), "1", 30*time.Second).Err()
		_ = s.writeCache(ctx, merchantID.String(), key, cached{RequestHash: requestHash, Status: "started"})
		return Record{MerchantID: merchantID, Key: key, RequestHash: requestHash, Status: "started"}, false, nil
	}

	existing, err := s.load(ctx, merchantID, key)
	if err != nil {
		return Record{}, false, err
	}
	if existing.RequestHash != requestHash {
		return Record{}, false, ErrConflict
	}
	if existing.Status == "completed" {
		_ = s.writeCache(ctx, merchantID.String(), key, cached{
			RequestHash:    existing.RequestHash,
			Status:         "completed",
			ResponseStatus: existing.ResponseStatus,
			ResponseBody:   existing.ResponseBody,
		})
		return existing, true, nil
	}

	// Another request owns the key. Wait briefly for it to finish.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
		existing, err = s.load(ctx, merchantID, key)
		if err != nil {
			return Record{}, false, err
		}
		if existing.RequestHash != requestHash {
			return Record{}, false, ErrConflict
		}
		if existing.Status == "completed" {
			return existing, true, nil
		}
	}
	return Record{}, false, ErrInProgress
}

func (s *Store) Complete(ctx context.Context, merchantID uuid.UUID, key string, status int, body []byte) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE idempotency_keys
		   SET status = 'completed', response_status = $3, response_body = $4
		 WHERE merchant_id = $1 AND idempotency_key = $2
	`, merchantID, key, status, body)
	if err != nil {
		return err
	}
	existing, loadErr := s.load(ctx, merchantID, key)
	if loadErr == nil {
		_ = s.writeCache(ctx, merchantID.String(), key, cached{
			RequestHash:    existing.RequestHash,
			Status:         "completed",
			ResponseStatus: status,
			ResponseBody:   body,
		})
	}
	_ = s.rdb.Del(ctx, lockKey(merchantID.String(), key)).Err()
	return nil
}

func (s *Store) Abort(ctx context.Context, merchantID uuid.UUID, key string) error {
	_, err := s.pool.Exec(ctx, `
		DELETE FROM idempotency_keys
		 WHERE merchant_id = $1 AND idempotency_key = $2 AND status = 'started'
	`, merchantID, key)
	_ = s.rdb.Del(ctx, redisKey(merchantID.String(), key), lockKey(merchantID.String(), key)).Err()
	return err
}

func (s *Store) PurgeExpired(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE expires_at < now()`)
	return err
}

func (s *Store) load(ctx context.Context, merchantID uuid.UUID, key string) (Record, error) {
	var rec Record
	err := s.pool.QueryRow(ctx, `
		SELECT merchant_id, idempotency_key, request_hash, status, COALESCE(response_status, 0), COALESCE(response_body, ''::bytea)
		  FROM idempotency_keys
		 WHERE merchant_id = $1 AND idempotency_key = $2 AND expires_at > now()
	`, merchantID, key).Scan(&rec.MerchantID, &rec.Key, &rec.RequestHash, &rec.Status, &rec.ResponseStatus, &rec.ResponseBody)
	if errors.Is(err, pgx.ErrNoRows) {
		return Record{}, fmt.Errorf("idempotency record missing")
	}
	return rec, err
}

func (s *Store) readCache(ctx context.Context, merchantID, key string) (cached, bool) {
	raw, err := s.rdb.Get(ctx, redisKey(merchantID, key)).Bytes()
	if err != nil {
		return cached{}, false
	}
	var c cached
	if err := json.Unmarshal(raw, &c); err != nil {
		return cached{}, false
	}
	return c, true
}

func (s *Store) writeCache(ctx context.Context, merchantID, key string, c cached) error {
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, redisKey(merchantID, key), raw, s.ttl).Err()
}

func Migrate(ctx context.Context, pool *pgxpool.Pool, sql string) error {
	_, err := pool.Exec(ctx, sql)
	return err
}

package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Worker struct {
	pool   *pgxpool.Pool
	client *http.Client
	log    *slog.Logger
}

func NewWorker(pool *pgxpool.Pool, timeout time.Duration, log *slog.Logger) *Worker {
	return &Worker{
		pool: pool,
		client: &http.Client{
			Timeout: timeout,
		},
		log: log,
	}
}

func Sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func SignatureHeader(secret string, body []byte, now time.Time) string {
	ts := strconv.FormatInt(now.Unix(), 10)
	return "t=" + ts + ",v1=" + Sign(secret, ts, body)
}

func Verify(secret, header string, body []byte) bool {
	var ts, sig string
	for _, part := range splitHeader(header) {
		if len(part) > 2 && part[:2] == "t=" {
			ts = part[2:]
		}
		if len(part) > 3 && part[:3] == "v1=" {
			sig = part[3:]
		}
	}
	if ts == "" || sig == "" {
		return false
	}
	expected := Sign(secret, ts, body)
	return hmac.Equal([]byte(expected), []byte(sig))
}

func splitHeader(header string) []string {
	var parts []string
	start := 0
	for i := 0; i <= len(header); i++ {
		if i == len(header) || header[i] == ',' {
			parts = append(parts, header[start:i])
			start = i + 1
		}
	}
	return parts
}

func (w *Worker) Run(ctx context.Context, onResult func(result string)) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.deliverBatch(ctx, onResult); err != nil {
				w.log.Error("webhook batch failed", "err", err)
			}
		}
	}
}

type pending struct {
	ID         uuid.UUID
	MerchantID uuid.UUID
	EventType  string
	Payload    []byte
	Attempts   int
}

func (w *Worker) deliverBatch(ctx context.Context, onResult func(result string)) error {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT d.id, d.merchant_id, d.event_type, d.payload, d.attempts
		  FROM webhook_deliveries d
		 WHERE d.status = 'pending' AND d.next_attempt_at <= now()
		 ORDER BY d.created_at ASC
		 LIMIT 20
		 FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return err
	}
	var batch []pending
	for rows.Next() {
		var p pending
		if err := rows.Scan(&p.ID, &p.MerchantID, &p.EventType, &p.Payload, &p.Attempts); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	for _, p := range batch {
		url, secret, err := merchantWebhook(ctx, tx, p.MerchantID)
		if err != nil {
			return err
		}
		if url == "" {
			if _, err = tx.Exec(ctx, `UPDATE webhook_deliveries SET status = 'skipped', delivered_at = now() WHERE id = $1`, p.ID); err != nil {
				return err
			}
			if onResult != nil {
				onResult("skipped")
			}
			continue
		}

		envelope, err := json.Marshal(map[string]any{
			"id":         p.ID,
			"type":       p.EventType,
			"created_at": time.Now().UTC(),
			"data":       json.RawMessage(p.Payload),
		})
		if err != nil {
			return err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(envelope))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Payments-Signature", SignatureHeader(secret, envelope, time.Now()))
		req.Header.Set("X-Payments-Event", p.EventType)

		resp, doErr := w.client.Do(req)
		attempts := p.Attempts + 1
		statusCode := 0
		if doErr == nil {
			statusCode = resp.StatusCode
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		if doErr == nil && statusCode >= 200 && statusCode < 300 {
			if _, err = tx.Exec(ctx, `
				UPDATE webhook_deliveries
				   SET status = 'delivered', attempts = $2, delivered_at = now(), last_error = NULL
				 WHERE id = $1
			`, p.ID, attempts); err != nil {
				return err
			}
			if onResult != nil {
				onResult("delivered")
			}
			continue
		}

		errMsg := "delivery failed"
		if doErr != nil {
			errMsg = doErr.Error()
		} else {
			errMsg = fmt.Sprintf("status %d", statusCode)
		}
		status := "pending"
		next := time.Now().Add(backoff(attempts))
		if attempts >= 6 {
			status = "failed"
		}
		if _, err = tx.Exec(ctx, `
			UPDATE webhook_deliveries
			   SET status = $2, attempts = $3, next_attempt_at = $4, last_error = $5
			 WHERE id = $1
		`, p.ID, status, attempts, next, errMsg); err != nil {
			return err
		}
		if onResult != nil {
			if status == "failed" {
				onResult("failed")
			} else {
				onResult("retry")
			}
		}
	}

	return tx.Commit(ctx)
}

func merchantWebhook(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID) (string, string, error) {
	var url, secret *string
	err := tx.QueryRow(ctx, `
		SELECT webhook_url, webhook_secret
		  FROM merchants
		 WHERE id = $1
	`, merchantID).Scan(&url, &secret)
	if err != nil {
		if err == pgx.ErrNoRows {
			return "", "", nil
		}
		// Control plane may not have migrated yet.
		return "", "", nil
	}
	outURL := ""
	outSecret := ""
	if url != nil {
		outURL = *url
	}
	if secret != nil {
		outSecret = *secret
	}
	return outURL, outSecret, nil
}

func backoff(attempts int) time.Duration {
	switch attempts {
	case 1:
		return time.Second
	case 2:
		return 5 * time.Second
	case 3:
		return 30 * time.Second
	case 4:
		return 2 * time.Minute
	default:
		return 10 * time.Minute
	}
}

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/avi30ch/payements-llm-gateway/gateway/internal/auth"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/fraud"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/idempotency"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/metrics"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/policy"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/proxy"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/ratelimit"
	"github.com/avi30ch/payements-llm-gateway/gateway/internal/spend"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type Server struct {
	log      *slog.Logger
	store    *policy.Store
	limiter  *ratelimit.Limiter
	spend    *spend.Limiter
	idemp    *idempotency.Store
	fraud    *fraud.Detector
	proxy    *proxy.Client
	metrics  *metrics.Metrics
	rdb      *redis.Client
	pool     *pgxpool.Pool
	payments string
}

func New(
	log *slog.Logger,
	store *policy.Store,
	limiter *ratelimit.Limiter,
	spendLimiter *spend.Limiter,
	idemp *idempotency.Store,
	detector *fraud.Detector,
	client *proxy.Client,
	m *metrics.Metrics,
	rdb *redis.Client,
	pool *pgxpool.Pool,
	paymentsURL string,
) *Server {
	return &Server{
		log:      log,
		store:    store,
		limiter:  limiter,
		spend:    spendLimiter,
		idemp:    idemp,
		fraud:    detector,
		proxy:    client,
		metrics:  m,
		rdb:      rdb,
		pool:     pool,
		payments: paymentsURL,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.Handle("GET /metrics", s.metrics.Handler())
	mux.HandleFunc("/", s.handleProxy)
	return s.withAccessLog(mux)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.rdb.Ping(ctx).Err(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "redis unavailable"})
		return
	}
	if err := s.pool.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "postgres unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleProxy(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := http.StatusOK
	defer func() {
		s.metrics.Observe(r.Method, status, time.Since(start))
	}()

	rawKey := auth.ExtractAPIKey(r)
	if rawKey == "" {
		s.metrics.AuthFail.Inc()
		status = http.StatusUnauthorized
		writeError(w, status, "unauthorized", "missing API key")
		return
	}

	rec, err := s.store.LookupKey(r.Context(), auth.HashKey(rawKey))
	if err != nil {
		s.log.Error("api key lookup failed", "err", err)
		status = http.StatusServiceUnavailable
		writeError(w, status, "unavailable", "auth backend unavailable")
		return
	}
	if rec == nil || rec.Status != "active" {
		s.metrics.AuthFail.Inc()
		status = http.StatusUnauthorized
		writeError(w, status, "unauthorized", "invalid API key")
		return
	}

	pol, err := s.store.LookupPolicy(r.Context(), rec.MerchantID)
	if err != nil {
		s.log.Error("policy lookup failed", "err", err, "merchant_id", rec.MerchantID)
		status = http.StatusServiceUnavailable
		writeError(w, status, "unavailable", "policy backend unavailable")
		return
	}
	if pol == nil {
		status = http.StatusForbidden
		writeError(w, status, "forbidden", "merchant has no limits configured")
		return
	}
	if !pol.Enabled {
		status = http.StatusForbidden
		writeError(w, status, "forbidden", "merchant is disabled")
		return
	}

	decision, err := s.limiter.Allow(r.Context(), rec.MerchantID, ratelimit.Policy{
		Algorithm:     pol.Algorithm,
		Limit:         pol.Limit,
		WindowSeconds: pol.WindowSeconds,
		Burst:         pol.Burst,
		RefillRate:    pol.RefillRate,
	})
	if err != nil {
		s.log.Error("rate limiter failed", "err", err, "merchant_id", rec.MerchantID)
		status = http.StatusServiceUnavailable
		writeError(w, status, "unavailable", "rate limiter unavailable")
		return
	}
	writeRateLimitHeaders(w, decision)
	if !decision.Allowed {
		s.store.RecordUsage(r.Context(), rec.MerchantID, false, 0)
		s.metrics.Limited.Inc()
		status = http.StatusTooManyRequests
		if decision.RetryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(decision.RetryAfter))
		}
		writeJSON(w, status, map[string]any{
			"error":       map[string]any{"code": "rate_limited", "message": "rate limit exceeded"},
			"retry_after": decision.RetryAfter,
		})
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		status = http.StatusBadRequest
		writeError(w, status, "invalid_request", "could not read request body")
		return
	}
	_ = r.Body.Close()

	mutating := r.Method == http.MethodPost && (r.URL.Path == "/v1/charges" || r.URL.Path == "/v1/refunds" || r.URL.Path == "/v1/transfers")
	merchantUUID, err := uuid.Parse(rec.MerchantID)
	if err != nil {
		status = http.StatusInternalServerError
		writeError(w, status, "internal_error", "invalid merchant id")
		return
	}

	var idempKey string
	if mutating {
		idempKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if idempKey == "" {
			status = http.StatusBadRequest
			writeError(w, status, "invalid_request", "Idempotency-Key is required")
			return
		}
		reqHash := idempotency.HashRequest(r.Method, r.URL.Path, body)
		existing, replay, err := s.idemp.Begin(r.Context(), merchantUUID, idempKey, reqHash)
		if err != nil {
			if errors.Is(err, idempotency.ErrConflict) {
				s.metrics.IdemConflict.Inc()
				status = http.StatusConflict
				writeError(w, status, "idempotency_conflict", "Idempotency-Key was reused with a different payload")
				return
			}
			if errors.Is(err, idempotency.ErrInProgress) {
				status = http.StatusConflict
				writeError(w, status, "idempotency_in_progress", "a request with this Idempotency-Key is still in progress")
				return
			}
			s.log.Error("idempotency begin failed", "err", err)
			status = http.StatusServiceUnavailable
			writeError(w, status, "unavailable", "idempotency store unavailable")
			return
		}
		if replay {
			s.metrics.Idempotent.Inc()
			status = existing.ResponseStatus
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Idempotent-Replayed", "true")
			w.WriteHeader(status)
			_, _ = w.Write(existing.ResponseBody)
			return
		}
	}

	var amountCents int64
	var cardFingerprint string
	if r.URL.Path == "/v1/charges" && r.Method == http.MethodPost {
		var payload struct {
			AmountCents     int64  `json:"amount_cents"`
			CardFingerprint string `json:"card_fingerprint"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			if mutating {
				_ = s.idemp.Abort(r.Context(), merchantUUID, idempKey)
			}
			status = http.StatusBadRequest
			writeError(w, status, "invalid_request", "request body must be valid JSON")
			return
		}
		amountCents = payload.AmountCents
		cardFingerprint = payload.CardFingerprint

		spendDecision, err := s.spend.Allow(r.Context(), rec.MerchantID, amountCents, spend.Policy{
			SpendLimitCents:       pol.SpendLimitCents,
			SpendWindowSeconds:    pol.SpendWindowSeconds,
			VelocityLimit:         pol.VelocityLimit,
			VelocityWindowSeconds: pol.VelocityWindowSeconds,
		})
		if err != nil {
			_ = s.idemp.Abort(r.Context(), merchantUUID, idempKey)
			status = http.StatusServiceUnavailable
			writeError(w, status, "unavailable", "spend limiter unavailable")
			return
		}
		if !spendDecision.Allowed {
			_ = s.idemp.Abort(r.Context(), merchantUUID, idempKey)
			s.metrics.SpendLimited.Inc()
			s.store.RecordUsage(r.Context(), rec.MerchantID, false, 0)
			status = http.StatusTooManyRequests
			writeError(w, status, spendDecision.Reason, "merchant spend or velocity limit exceeded")
			return
		}

		fraudResult, err := s.fraud.Evaluate(r.Context(), rec.MerchantID, clientIP(r), r.Header.Get("X-Device-Id"), cardFingerprint, amountCents, fraud.Policy{
			FlagZScore:    pol.FraudFlagZScore,
			BlockZScore:   pol.FraudBlockZScore,
			CardFlag:      pol.FraudCardFlag,
			CardBlock:     pol.FraudCardBlock,
			VelocityFlag:  pol.FraudVelocityFlag,
			VelocityBlock: pol.FraudVelocityBlock,
		})
		if err != nil {
			s.spend.Refund(r.Context(), rec.MerchantID, amountCents, spend.Policy{
				SpendWindowSeconds:    pol.SpendWindowSeconds,
				VelocityWindowSeconds: pol.VelocityWindowSeconds,
			})
			_ = s.idemp.Abort(r.Context(), merchantUUID, idempKey)
			status = http.StatusServiceUnavailable
			writeError(w, status, "unavailable", "fraud detector unavailable")
			return
		}
		if fraudResult.Flagged || fraudResult.Blocked {
			s.emitAlert(r.Context(), rec.MerchantID, pol, fraudResult, amountCents, cardFingerprint, clientIP(r))
		}
		if fraudResult.Blocked {
			s.metrics.FraudBlock.Inc()
			s.spend.Refund(r.Context(), rec.MerchantID, amountCents, spend.Policy{
				SpendWindowSeconds:    pol.SpendWindowSeconds,
				VelocityWindowSeconds: pol.VelocityWindowSeconds,
			})
			status = http.StatusForbidden
			respBody, _ := json.Marshal(map[string]any{
				"error":   map[string]string{"code": "fraud_blocked", "message": "charge blocked by anomaly rules"},
				"signals": fraudResult.Signals,
			})
			_ = s.idemp.Complete(r.Context(), merchantUUID, idempKey, status, respBody)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(respBody)
			return
		}
		if fraudResult.Flagged {
			s.metrics.FraudFlag.Inc()
			w.Header().Set("X-Fraud-Flagged", "true")
		}
	}

	upstream := pol.UpstreamURL
	if upstream == "" {
		upstream = s.payments
	}
	resp, err := s.proxy.Forward(r, upstream, rec.MerchantID, body)
	if err != nil {
		s.log.Error("upstream failed", "err", err)
		if amountCents > 0 {
			s.spend.Refund(r.Context(), rec.MerchantID, amountCents, spend.Policy{
				SpendWindowSeconds:    pol.SpendWindowSeconds,
				VelocityWindowSeconds: pol.VelocityWindowSeconds,
			})
		}
		if mutating {
			_ = s.idemp.Abort(r.Context(), merchantUUID, idempKey)
		}
		status = http.StatusBadGateway
		writeError(w, status, "bad_gateway", "payments backend unavailable")
		return
	}

	if mutating {
		if resp.Status >= 500 {
			_ = s.idemp.Abort(r.Context(), merchantUUID, idempKey)
			if amountCents > 0 {
				s.spend.Refund(r.Context(), rec.MerchantID, amountCents, spend.Policy{
					SpendWindowSeconds:    pol.SpendWindowSeconds,
					VelocityWindowSeconds: pol.VelocityWindowSeconds,
				})
			}
		} else {
			_ = s.idemp.Complete(r.Context(), merchantUUID, idempKey, resp.Status, resp.Body)
		}
	}

	s.metrics.Allowed.Inc()
	s.store.RecordUsage(r.Context(), rec.MerchantID, true, amountCents)
	status = resp.Status
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	if replayed := resp.Header.Get("Idempotent-Replayed"); replayed != "" {
		w.Header().Set("Idempotent-Replayed", replayed)
	}
	w.WriteHeader(status)
	_, _ = w.Write(resp.Body)
}

func (s *Server) emitAlert(ctx context.Context, merchantID string, pol *policy.MerchantPolicy, result fraud.Result, amountCents int64, card, ip string) {
	action := "flag"
	if result.Blocked {
		action = "block"
	}
	payload, _ := json.Marshal(map[string]any{
		"merchant_id":      merchantID,
		"action":           action,
		"signals":          result.Signals,
		"amount_cents":     amountCents,
		"card_fingerprint": card,
		"ip":               ip,
	})
	_, err := s.pool.Exec(ctx, `
		INSERT INTO alerts (merchant_id, action, rule, detail, payload)
		VALUES ($1, $2, $3, $4, $5::jsonb)
	`, merchantID, action, firstRule(result), firstDetail(result), payload)
	if err != nil {
		s.log.Error("failed to persist alert", "err", err)
	}
	if pol.WebhookURL == "" {
		return
	}
	go s.deliverAlertWebhook(pol.WebhookURL, pol.WebhookSecret, payload)
}

func (s *Server) deliverAlertWebhook(url, secret string, payload []byte) {
	envelope, _ := json.Marshal(map[string]any{
		"type":       "fraud.alert",
		"created_at": time.Now().UTC(),
		"data":       json.RawMessage(payload),
	})
	for attempt := 1; attempt <= 4; attempt++ {
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(envelope))
		if err != nil {
			return
		}
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Payments-Event", "fraud.alert")
		req.Header.Set("X-Payments-Signature", signWebhook(secret, ts, envelope))
		client := &http.Client{Timeout: 4 * time.Second}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return
			}
		}
		time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
	}
}

func firstRule(result fraud.Result) string {
	if len(result.Signals) == 0 {
		return "unknown"
	}
	return result.Signals[0].Rule
}

func firstDetail(result fraud.Result) string {
	if len(result.Signals) == 0 {
		return ""
	}
	return result.Signals[0].Detail
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		parts := strings.Split(xff, ",")
		return strings.TrimSpace(parts[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func writeRateLimitHeaders(w http.ResponseWriter, d ratelimit.Decision) {
	w.Header().Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(d.ResetUnix, 10))
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{"code": code, "message": message},
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (s *Server) withAccessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" || r.URL.Path == "/metrics" {
			return
		}
		s.log.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rw.status,
			"duration_ms", time.Since(start).Milliseconds(),
			"remote", r.RemoteAddr,
		)
	})
}

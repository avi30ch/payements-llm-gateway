package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/avi30ch/payements-llm-gateway/payments/internal/ledger"
	"github.com/avi30ch/payements-llm-gateway/payments/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Server struct {
	log           *slog.Logger
	store         *ledger.Store
	pool          *pgxpool.Pool
	metrics       *metrics.Metrics
	internalToken string
}

func New(log *slog.Logger, store *ledger.Store, pool *pgxpool.Pool, m *metrics.Metrics, internalToken string) *Server {
	return &Server{log: log, store: store, pool: pool, metrics: m, internalToken: internalToken}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.Handle("GET /metrics", s.metrics.Handler())
	mux.HandleFunc("POST /v1/charges", s.withInternal(s.handleCreateCharge))
	mux.HandleFunc("GET /v1/charges/{id}", s.withInternal(s.handleGetCharge))
	mux.HandleFunc("POST /v1/refunds", s.withInternal(s.handleCreateRefund))
	mux.HandleFunc("POST /v1/transfers", s.withInternal(s.handleCreateTransfer))
	mux.HandleFunc("GET /v1/balance", s.withInternal(s.handleBalance))
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "payments"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if err := s.pool.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "postgres unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) withInternal(next func(http.ResponseWriter, *http.Request, uuid.UUID)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		status := http.StatusOK
		defer func() {
			s.metrics.Observe(r.URL.Path, r.Method, status, time.Since(start))
		}()

		if r.Header.Get("X-Internal-Token") != s.internalToken {
			status = http.StatusUnauthorized
			writeError(w, status, "unauthorized", "missing or invalid internal token")
			return
		}
		merchantID, err := uuid.Parse(strings.TrimSpace(r.Header.Get("X-Merchant-Id")))
		if err != nil {
			status = http.StatusBadRequest
			writeError(w, status, "invalid_request", "X-Merchant-Id must be a UUID")
			return
		}
		rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next(rw, r, merchantID)
		status = rw.status
	}
}

func (s *Server) handleCreateCharge(w http.ResponseWriter, r *http.Request, merchantID uuid.UUID) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "Idempotency-Key is required")
		return
	}
	var body struct {
		AmountCents     int64  `json:"amount_cents"`
		Currency        string `json:"currency"`
		CardFingerprint string `json:"card_fingerprint"`
		Description     string `json:"description"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	charge, replay, err := s.store.CreateCharge(r.Context(), ledger.ChargeInput{
		MerchantID:      merchantID,
		AmountCents:     body.AmountCents,
		Currency:        body.Currency,
		CardFingerprint: body.CardFingerprint,
		Description:     body.Description,
		IdempotencyKey:  key,
	})
	if err != nil {
		s.writeLedgerError(w, err)
		return
	}
	if !replay {
		s.metrics.Charges.Inc()
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, status, map[string]any{"data": charge})
}

func (s *Server) handleGetCharge(w http.ResponseWriter, r *http.Request, merchantID uuid.UUID) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "charge id must be a UUID")
		return
	}
	charge, err := s.store.GetCharge(r.Context(), merchantID, id)
	if err != nil {
		s.writeLedgerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": charge})
}

func (s *Server) handleCreateRefund(w http.ResponseWriter, r *http.Request, merchantID uuid.UUID) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "Idempotency-Key is required")
		return
	}
	var body struct {
		ChargeID    string `json:"charge_id"`
		AmountCents int64  `json:"amount_cents"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	chargeID, err := uuid.Parse(body.ChargeID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "charge_id must be a UUID")
		return
	}
	refund, replay, err := s.store.CreateRefund(r.Context(), ledger.RefundInput{
		MerchantID:     merchantID,
		ChargeID:       chargeID,
		AmountCents:    body.AmountCents,
		IdempotencyKey: key,
	})
	if err != nil {
		s.writeLedgerError(w, err)
		return
	}
	if !replay {
		s.metrics.Refunds.Inc()
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, status, map[string]any{"data": refund})
}

func (s *Server) handleCreateTransfer(w http.ResponseWriter, r *http.Request, merchantID uuid.UUID) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "Idempotency-Key is required")
		return
	}
	var body struct {
		DestinationMerchantID string `json:"destination_merchant_id"`
		AmountCents           int64  `json:"amount_cents"`
		Currency              string `json:"currency"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	dest, err := uuid.Parse(body.DestinationMerchantID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "destination_merchant_id must be a UUID")
		return
	}
	transfer, replay, err := s.store.CreateTransfer(r.Context(), ledger.TransferInput{
		SourceMerchantID:      merchantID,
		DestinationMerchantID: dest,
		AmountCents:           body.AmountCents,
		Currency:              body.Currency,
		IdempotencyKey:        key,
	})
	if err != nil {
		s.writeLedgerError(w, err)
		return
	}
	if !replay {
		s.metrics.Transfers.Inc()
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, status, map[string]any{"data": transfer})
}

func (s *Server) handleBalance(w http.ResponseWriter, r *http.Request, merchantID uuid.UUID) {
	currency := r.URL.Query().Get("currency")
	if currency == "" {
		currency = "USD"
	}
	balance, err := s.store.Balance(r.Context(), merchantID, currency)
	if err != nil {
		s.writeLedgerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data": map[string]any{
			"merchant_id":   merchantID,
			"currency":      currency,
			"balance_cents": balance,
		},
	})
}

func (s *Server) writeLedgerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ledger.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ledger.ErrInsufficientFunds):
		writeError(w, http.StatusConflict, "insufficient_funds", err.Error())
	case errors.Is(err, ledger.ErrInvalidAmount), errors.Is(err, ledger.ErrRefundExceedsCharge), errors.Is(err, ledger.ErrSameMerchant):
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, "idempotency_conflict", err.Error())
	default:
		s.log.Error("ledger error", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func decodeJSON(r *http.Request, dest any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dest); err != nil {
		return errors.New("request body must be valid JSON")
	}
	return nil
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

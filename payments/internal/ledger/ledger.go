package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	AccountMerchantPayable = "merchant_payable"
	AccountCardClearing    = "card_clearing"
)

var (
	ErrNotFound            = errors.New("not found")
	ErrInsufficientFunds   = errors.New("insufficient funds")
	ErrInvalidAmount       = errors.New("amount_cents must be a positive integer")
	ErrRefundExceedsCharge = errors.New("refund exceeds remaining charge amount")
	ErrSameMerchant        = errors.New("cannot transfer to the same merchant")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different payload")
)

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

type Charge struct {
	ID              uuid.UUID `json:"id"`
	MerchantID      uuid.UUID `json:"merchant_id"`
	AmountCents     int64     `json:"amount_cents"`
	Currency        string    `json:"currency"`
	Status          string    `json:"status"`
	CardFingerprint string    `json:"card_fingerprint"`
	Description     string    `json:"description"`
	IdempotencyKey  string    `json:"idempotency_key"`
	CreatedAt       time.Time `json:"created_at"`
}

type Refund struct {
	ID             uuid.UUID `json:"id"`
	MerchantID     uuid.UUID `json:"merchant_id"`
	ChargeID       uuid.UUID `json:"charge_id"`
	AmountCents    int64     `json:"amount_cents"`
	Currency       string    `json:"currency"`
	Status         string    `json:"status"`
	IdempotencyKey string    `json:"idempotency_key"`
	CreatedAt      time.Time `json:"created_at"`
}

type Transfer struct {
	ID                    uuid.UUID `json:"id"`
	SourceMerchantID      uuid.UUID `json:"source_merchant_id"`
	DestinationMerchantID uuid.UUID `json:"destination_merchant_id"`
	AmountCents           int64     `json:"amount_cents"`
	Currency              string    `json:"currency"`
	Status                string    `json:"status"`
	IdempotencyKey        string    `json:"idempotency_key"`
	CreatedAt             time.Time `json:"created_at"`
}

type ChargeInput struct {
	MerchantID      uuid.UUID
	AmountCents     int64
	Currency        string
	CardFingerprint string
	Description     string
	IdempotencyKey  string
}

type RefundInput struct {
	MerchantID     uuid.UUID
	ChargeID       uuid.UUID
	AmountCents    int64
	IdempotencyKey string
}

type TransferInput struct {
	SourceMerchantID      uuid.UUID
	DestinationMerchantID uuid.UUID
	AmountCents           int64
	Currency              string
	IdempotencyKey        string
}

func (s *Store) EnsureMerchantAccounts(ctx context.Context, merchantID uuid.UUID, currency string) error {
	if currency == "" {
		currency = "USD"
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO accounts (merchant_id, name, currency)
		VALUES ($1, $2, $3)
		ON CONFLICT DO NOTHING
	`, merchantID, AccountMerchantPayable, currency)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO accounts (merchant_id, name, currency)
		SELECT NULL, $1, $2
		WHERE NOT EXISTS (
			SELECT 1 FROM accounts WHERE merchant_id IS NULL AND name = $1 AND currency = $2
		)
	`, AccountCardClearing, currency)
	return err
}

func (s *Store) Balance(ctx context.Context, merchantID uuid.UUID, currency string) (int64, error) {
	if currency == "" {
		currency = "USD"
	}
	if err := s.EnsureMerchantAccounts(ctx, merchantID, currency); err != nil {
		return 0, err
	}
	var balance int64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(-SUM(e.amount_cents), 0)
		  FROM accounts a
		  LEFT JOIN ledger_entries e ON e.account_id = a.id
		 WHERE a.merchant_id = $1 AND a.name = $2 AND a.currency = $3
	`, merchantID, AccountMerchantPayable, currency).Scan(&balance)
	return balance, err
}

func (s *Store) CreateCharge(ctx context.Context, in ChargeInput) (Charge, bool, error) {
	if in.AmountCents <= 0 {
		return Charge{}, false, ErrInvalidAmount
	}
	if in.Currency == "" {
		in.Currency = "USD"
	}
	if in.CardFingerprint == "" {
		return Charge{}, false, fmt.Errorf("card_fingerprint is required")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Charge{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	existing, err := scanCharge(tx.QueryRow(ctx, `
		SELECT id, merchant_id, amount_cents, currency, status, card_fingerprint, description, idempotency_key, created_at
		  FROM charges
		 WHERE merchant_id = $1 AND idempotency_key = $2
	`, in.MerchantID, in.IdempotencyKey))
	if err == nil {
		if existing.AmountCents != in.AmountCents || existing.Currency != in.Currency || existing.CardFingerprint != in.CardFingerprint {
			return Charge{}, false, ErrIdempotencyConflict
		}
		return existing, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Charge{}, false, err
	}

	if err := ensureAccountsTx(ctx, tx, in.MerchantID, in.Currency); err != nil {
		return Charge{}, false, err
	}

	chargeID := uuid.New()
	var created Charge
	err = tx.QueryRow(ctx, `
		INSERT INTO charges (id, merchant_id, amount_cents, currency, status, card_fingerprint, description, idempotency_key)
		VALUES ($1, $2, $3, $4, 'succeeded', $5, $6, $7)
		RETURNING id, merchant_id, amount_cents, currency, status, card_fingerprint, description, idempotency_key, created_at
	`, chargeID, in.MerchantID, in.AmountCents, in.Currency, in.CardFingerprint, in.Description, in.IdempotencyKey).Scan(
		&created.ID, &created.MerchantID, &created.AmountCents, &created.Currency, &created.Status,
		&created.CardFingerprint, &created.Description, &created.IdempotencyKey, &created.CreatedAt,
	)
	if err != nil {
		// Concurrent insert of the same idempotency key: return the winner.
		if isUniqueViolation(err) {
			_ = tx.Rollback(ctx)
			replay, replayErr := s.chargeByIdempotency(ctx, in.MerchantID, in.IdempotencyKey)
			if replayErr != nil {
				return Charge{}, false, replayErr
			}
			if replay.AmountCents != in.AmountCents || replay.Currency != in.Currency || replay.CardFingerprint != in.CardFingerprint {
				return Charge{}, false, ErrIdempotencyConflict
			}
			return replay, true, nil
		}
		return Charge{}, false, err
	}

	if err := postEntries(ctx, tx, in.MerchantID, "charge", created.ID, []posting{
		{merchantID: uuid.Nil, name: AccountCardClearing, currency: in.Currency, amount: in.AmountCents},
		{merchantID: in.MerchantID, name: AccountMerchantPayable, currency: in.Currency, amount: -in.AmountCents},
	}); err != nil {
		return Charge{}, false, err
	}

	if err := enqueueWebhook(ctx, tx, in.MerchantID, "charge.succeeded", created); err != nil {
		return Charge{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Charge{}, false, err
	}
	return created, false, nil
}

func (s *Store) GetCharge(ctx context.Context, merchantID, chargeID uuid.UUID) (Charge, error) {
	c, err := scanCharge(s.pool.QueryRow(ctx, `
		SELECT id, merchant_id, amount_cents, currency, status, card_fingerprint, description, idempotency_key, created_at
		  FROM charges
		 WHERE id = $1 AND merchant_id = $2
	`, chargeID, merchantID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Charge{}, ErrNotFound
	}
	return c, err
}

func (s *Store) CreateRefund(ctx context.Context, in RefundInput) (Refund, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Refund{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	existing, err := scanRefund(tx.QueryRow(ctx, `
		SELECT id, merchant_id, charge_id, amount_cents, currency, status, idempotency_key, created_at
		  FROM refunds
		 WHERE merchant_id = $1 AND idempotency_key = $2
	`, in.MerchantID, in.IdempotencyKey))
	if err == nil {
		if existing.ChargeID != in.ChargeID || (in.AmountCents > 0 && existing.AmountCents != in.AmountCents) {
			return Refund{}, false, ErrIdempotencyConflict
		}
		return existing, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, false, err
	}

	charge, err := scanCharge(tx.QueryRow(ctx, `
		SELECT id, merchant_id, amount_cents, currency, status, card_fingerprint, description, idempotency_key, created_at
		  FROM charges
		 WHERE id = $1 AND merchant_id = $2
		 FOR UPDATE
	`, in.ChargeID, in.MerchantID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, false, ErrNotFound
	}
	if err != nil {
		return Refund{}, false, err
	}

	var refunded int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(SUM(amount_cents), 0) FROM refunds WHERE charge_id = $1 AND status = 'succeeded'`, charge.ID).Scan(&refunded); err != nil {
		return Refund{}, false, err
	}
	amount := in.AmountCents
	if amount <= 0 {
		amount = charge.AmountCents - refunded
	}
	if amount <= 0 {
		return Refund{}, false, ErrInvalidAmount
	}
	if refunded+amount > charge.AmountCents {
		return Refund{}, false, ErrRefundExceedsCharge
	}

	if err := lockMerchantAccount(ctx, tx, in.MerchantID, charge.Currency); err != nil {
		return Refund{}, false, err
	}
	balance, err := merchantBalanceTx(ctx, tx, in.MerchantID, charge.Currency)
	if err != nil {
		return Refund{}, false, err
	}
	if balance < amount {
		return Refund{}, false, ErrInsufficientFunds
	}

	refundID := uuid.New()
	var created Refund
	err = tx.QueryRow(ctx, `
		INSERT INTO refunds (id, merchant_id, charge_id, amount_cents, currency, status, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, 'succeeded', $6)
		RETURNING id, merchant_id, charge_id, amount_cents, currency, status, idempotency_key, created_at
	`, refundID, in.MerchantID, charge.ID, amount, charge.Currency, in.IdempotencyKey).Scan(
		&created.ID, &created.MerchantID, &created.ChargeID, &created.AmountCents, &created.Currency,
		&created.Status, &created.IdempotencyKey, &created.CreatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			_ = tx.Rollback(ctx)
			replay, replayErr := s.refundByIdempotency(ctx, in.MerchantID, in.IdempotencyKey)
			if replayErr != nil {
				return Refund{}, false, replayErr
			}
			return replay, true, nil
		}
		return Refund{}, false, err
	}

	if err := postEntries(ctx, tx, in.MerchantID, "refund", created.ID, []posting{
		{merchantID: in.MerchantID, name: AccountMerchantPayable, currency: charge.Currency, amount: amount},
		{merchantID: uuid.Nil, name: AccountCardClearing, currency: charge.Currency, amount: -amount},
	}); err != nil {
		return Refund{}, false, err
	}
	if err := enqueueWebhook(ctx, tx, in.MerchantID, "refund.succeeded", created); err != nil {
		return Refund{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Refund{}, false, err
	}
	return created, false, nil
}

func (s *Store) CreateTransfer(ctx context.Context, in TransferInput) (Transfer, bool, error) {
	if in.AmountCents <= 0 {
		return Transfer{}, false, ErrInvalidAmount
	}
	if in.SourceMerchantID == in.DestinationMerchantID {
		return Transfer{}, false, ErrSameMerchant
	}
	if in.Currency == "" {
		in.Currency = "USD"
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Transfer{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	existing, err := scanTransfer(tx.QueryRow(ctx, `
		SELECT id, source_merchant_id, destination_merchant_id, amount_cents, currency, status, idempotency_key, created_at
		  FROM transfers
		 WHERE source_merchant_id = $1 AND idempotency_key = $2
	`, in.SourceMerchantID, in.IdempotencyKey))
	if err == nil {
		if existing.DestinationMerchantID != in.DestinationMerchantID || existing.AmountCents != in.AmountCents || existing.Currency != in.Currency {
			return Transfer{}, false, ErrIdempotencyConflict
		}
		return existing, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Transfer{}, false, err
	}

	if err := ensureAccountsTx(ctx, tx, in.SourceMerchantID, in.Currency); err != nil {
		return Transfer{}, false, err
	}
	if err := ensureAccountsTx(ctx, tx, in.DestinationMerchantID, in.Currency); err != nil {
		return Transfer{}, false, err
	}

	// Lock both payable accounts in UUID order so concurrent opposite transfers cannot deadlock.
	first, second := in.SourceMerchantID, in.DestinationMerchantID
	if first.String() > second.String() {
		first, second = second, first
	}
	if err := lockMerchantAccount(ctx, tx, first, in.Currency); err != nil {
		return Transfer{}, false, err
	}
	if err := lockMerchantAccount(ctx, tx, second, in.Currency); err != nil {
		return Transfer{}, false, err
	}

	balance, err := merchantBalanceTx(ctx, tx, in.SourceMerchantID, in.Currency)
	if err != nil {
		return Transfer{}, false, err
	}
	if balance < in.AmountCents {
		return Transfer{}, false, ErrInsufficientFunds
	}

	transferID := uuid.New()
	var created Transfer
	err = tx.QueryRow(ctx, `
		INSERT INTO transfers (id, source_merchant_id, destination_merchant_id, amount_cents, currency, status, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, 'succeeded', $6)
		RETURNING id, source_merchant_id, destination_merchant_id, amount_cents, currency, status, idempotency_key, created_at
	`, transferID, in.SourceMerchantID, in.DestinationMerchantID, in.AmountCents, in.Currency, in.IdempotencyKey).Scan(
		&created.ID, &created.SourceMerchantID, &created.DestinationMerchantID, &created.AmountCents,
		&created.Currency, &created.Status, &created.IdempotencyKey, &created.CreatedAt,
	)
	if err != nil {
		if isUniqueViolation(err) {
			_ = tx.Rollback(ctx)
			replay, replayErr := s.transferByIdempotency(ctx, in.SourceMerchantID, in.IdempotencyKey)
			if replayErr != nil {
				return Transfer{}, false, replayErr
			}
			return replay, true, nil
		}
		return Transfer{}, false, err
	}

	if err := postEntries(ctx, tx, in.SourceMerchantID, "transfer", created.ID, []posting{
		{merchantID: in.SourceMerchantID, name: AccountMerchantPayable, currency: in.Currency, amount: in.AmountCents},
		{merchantID: in.DestinationMerchantID, name: AccountMerchantPayable, currency: in.Currency, amount: -in.AmountCents},
	}); err != nil {
		return Transfer{}, false, err
	}
	if err := enqueueWebhook(ctx, tx, in.SourceMerchantID, "transfer.succeeded", created); err != nil {
		return Transfer{}, false, err
	}
	if err := enqueueWebhook(ctx, tx, in.DestinationMerchantID, "transfer.received", created); err != nil {
		return Transfer{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Transfer{}, false, err
	}
	return created, false, nil
}

func (s *Store) CountCharges(ctx context.Context, merchantID uuid.UUID) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM charges WHERE merchant_id = $1`, merchantID).Scan(&n)
	return n, err
}

type posting struct {
	merchantID uuid.UUID
	name       string
	currency   string
	amount     int64
}

func postEntries(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID, kind string, ref uuid.UUID, posts []posting) error {
	var txnID uuid.UUID
	if err := tx.QueryRow(ctx, `
		INSERT INTO ledger_transactions (merchant_id, kind, reference_id)
		VALUES ($1, $2, $3)
		RETURNING id
	`, merchantID, kind, ref).Scan(&txnID); err != nil {
		return err
	}
	for _, p := range posts {
		accountID, err := accountIDTx(ctx, tx, p.merchantID, p.name, p.currency)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO ledger_entries (transaction_id, account_id, amount_cents)
			VALUES ($1, $2, $3)
		`, txnID, accountID, p.amount); err != nil {
			return err
		}
	}
	return nil
}

func ensureAccountsTx(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID, currency string) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO accounts (merchant_id, name, currency)
		VALUES ($1, $2, $3)
		ON CONFLICT DO NOTHING
	`, merchantID, AccountMerchantPayable, currency); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO accounts (merchant_id, name, currency)
		SELECT NULL, $1, $2
		WHERE NOT EXISTS (
			SELECT 1 FROM accounts WHERE merchant_id IS NULL AND name = $1 AND currency = $2
		)
	`, AccountCardClearing, currency)
	return err
}

func lockMerchantAccount(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID, currency string) error {
	var id uuid.UUID
	return tx.QueryRow(ctx, `
		SELECT id FROM accounts
		 WHERE merchant_id = $1 AND name = $2 AND currency = $3
		 FOR UPDATE
	`, merchantID, AccountMerchantPayable, currency).Scan(&id)
}

func merchantBalanceTx(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID, currency string) (int64, error) {
	var balance int64
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(-SUM(e.amount_cents), 0)
		  FROM accounts a
		  LEFT JOIN ledger_entries e ON e.account_id = a.id
		 WHERE a.merchant_id = $1 AND a.name = $2 AND a.currency = $3
	`, merchantID, AccountMerchantPayable, currency).Scan(&balance)
	return balance, err
}

func accountIDTx(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID, name, currency string) (uuid.UUID, error) {
	var id uuid.UUID
	var err error
	if merchantID == uuid.Nil {
		err = tx.QueryRow(ctx, `
			SELECT id FROM accounts WHERE merchant_id IS NULL AND name = $1 AND currency = $2
		`, name, currency).Scan(&id)
	} else {
		err = tx.QueryRow(ctx, `
			SELECT id FROM accounts WHERE merchant_id = $1 AND name = $2 AND currency = $3
		`, merchantID, name, currency).Scan(&id)
	}
	return id, err
}

func enqueueWebhook(ctx context.Context, tx pgx.Tx, merchantID uuid.UUID, eventType string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO webhook_deliveries (merchant_id, event_type, payload, status)
		VALUES ($1, $2, $3::jsonb, 'pending')
	`, merchantID, eventType, body)
	return err
}

func (s *Store) chargeByIdempotency(ctx context.Context, merchantID uuid.UUID, key string) (Charge, error) {
	return scanCharge(s.pool.QueryRow(ctx, `
		SELECT id, merchant_id, amount_cents, currency, status, card_fingerprint, description, idempotency_key, created_at
		  FROM charges WHERE merchant_id = $1 AND idempotency_key = $2
	`, merchantID, key))
}

func (s *Store) refundByIdempotency(ctx context.Context, merchantID uuid.UUID, key string) (Refund, error) {
	return scanRefund(s.pool.QueryRow(ctx, `
		SELECT id, merchant_id, charge_id, amount_cents, currency, status, idempotency_key, created_at
		  FROM refunds WHERE merchant_id = $1 AND idempotency_key = $2
	`, merchantID, key))
}

func (s *Store) transferByIdempotency(ctx context.Context, merchantID uuid.UUID, key string) (Transfer, error) {
	return scanTransfer(s.pool.QueryRow(ctx, `
		SELECT id, source_merchant_id, destination_merchant_id, amount_cents, currency, status, idempotency_key, created_at
		  FROM transfers WHERE source_merchant_id = $1 AND idempotency_key = $2
	`, merchantID, key))
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanCharge(row rowScanner) (Charge, error) {
	var c Charge
	err := row.Scan(&c.ID, &c.MerchantID, &c.AmountCents, &c.Currency, &c.Status, &c.CardFingerprint, &c.Description, &c.IdempotencyKey, &c.CreatedAt)
	return c, err
}

func scanRefund(row rowScanner) (Refund, error) {
	var r Refund
	err := row.Scan(&r.ID, &r.MerchantID, &r.ChargeID, &r.AmountCents, &r.Currency, &r.Status, &r.IdempotencyKey, &r.CreatedAt)
	return r, err
}

func scanTransfer(row rowScanner) (Transfer, error) {
	var t Transfer
	err := row.Scan(&t.ID, &t.SourceMerchantID, &t.DestinationMerchantID, &t.AmountCents, &t.Currency, &t.Status, &t.IdempotencyKey, &t.CreatedAt)
	return t, err
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

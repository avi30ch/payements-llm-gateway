package ledger_test

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/avi30ch/payements-llm-gateway/payments/internal/db"
	"github.com/avi30ch/payements-llm-gateway/payments/internal/ledger"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestChargeCreditsMerchantAndStaysBalanced(t *testing.T) {
	store, pool := testStore(t)
	merchant := uuid.New()
	ctx := context.Background()

	charge, replay, err := store.CreateCharge(ctx, ledger.ChargeInput{
		MerchantID:      merchant,
		AmountCents:     2500,
		Currency:        "USD",
		CardFingerprint: "fp_visa",
		IdempotencyKey:  "chg-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if replay {
		t.Fatal("first charge should not be a replay")
	}

	balance, err := store.Balance(ctx, merchant, "USD")
	if err != nil {
		t.Fatal(err)
	}
	if balance != 2500 {
		t.Fatalf("balance = %d, want 2500", balance)
	}

	var sum int64
	if err := pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(e.amount_cents), 0)
		  FROM ledger_entries e
		  JOIN ledger_transactions t ON t.id = e.transaction_id
		 WHERE t.reference_id = $1
	`, charge.ID).Scan(&sum); err != nil {
		t.Fatal(err)
	}
	if sum != 0 {
		t.Fatalf("ledger entries sum to %d, want 0", sum)
	}
}

func TestChargeIdempotencyDoesNotDoubleCredit(t *testing.T) {
	store, _ := testStore(t)
	merchant := uuid.New()
	ctx := context.Background()
	in := ledger.ChargeInput{
		MerchantID:      merchant,
		AmountCents:     1800,
		Currency:        "USD",
		CardFingerprint: "fp_mc",
		IdempotencyKey:  "same-key",
	}

	first, _, err := store.CreateCharge(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	second, replay, err := store.CreateCharge(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if !replay {
		t.Fatal("second charge should replay")
	}
	if first.ID != second.ID {
		t.Fatalf("replay returned a different charge")
	}
	balance, err := store.Balance(ctx, merchant, "USD")
	if err != nil {
		t.Fatal(err)
	}
	if balance != 1800 {
		t.Fatalf("balance = %d, want 1800", balance)
	}
}

func TestConcurrentTransfersCannotOverdraw(t *testing.T) {
	store, _ := testStore(t)
	src := uuid.New()
	dst := uuid.New()
	ctx := context.Background()

	if _, _, err := store.CreateCharge(ctx, ledger.ChargeInput{
		MerchantID:      src,
		AmountCents:     1000,
		Currency:        "USD",
		CardFingerprint: "fp_src",
		IdempotencyKey:  "fund",
	}); err != nil {
		t.Fatal(err)
	}

	var success atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, err := store.CreateTransfer(ctx, ledger.TransferInput{
				SourceMerchantID:      src,
				DestinationMerchantID: dst,
				AmountCents:           200,
				Currency:              "USD",
				IdempotencyKey:        uuid.NewString(),
			})
			if err == nil {
				success.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if success.Load() != 5 {
		t.Fatalf("successful transfers = %d, want 5", success.Load())
	}
	srcBal, err := store.Balance(ctx, src, "USD")
	if err != nil {
		t.Fatal(err)
	}
	dstBal, err := store.Balance(ctx, dst, "USD")
	if err != nil {
		t.Fatal(err)
	}
	if srcBal != 0 {
		t.Fatalf("source balance = %d, want 0", srcBal)
	}
	if dstBal != 1000 {
		t.Fatalf("destination balance = %d, want 1000", dstBal)
	}
}

func TestRefundReducesBalance(t *testing.T) {
	store, _ := testStore(t)
	merchant := uuid.New()
	ctx := context.Background()
	charge, _, err := store.CreateCharge(ctx, ledger.ChargeInput{
		MerchantID:      merchant,
		AmountCents:     3000,
		Currency:        "USD",
		CardFingerprint: "fp_amex",
		IdempotencyKey:  "chg-refund",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CreateRefund(ctx, ledger.RefundInput{
		MerchantID:     merchant,
		ChargeID:       charge.ID,
		AmountCents:    1000,
		IdempotencyKey: "rf-1",
	}); err != nil {
		t.Fatal(err)
	}
	balance, err := store.Balance(ctx, merchant, "USD")
	if err != nil {
		t.Fatal(err)
	}
	if balance != 2000 {
		t.Fatalf("balance = %d, want 2000", balance)
	}
}

func testStore(t *testing.T) (*ledger.Store, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = "postgres://payments:payments@127.0.0.1:5432/payments_test"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := db.Connect(ctx, url)
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return ledger.New(pool), pool
}

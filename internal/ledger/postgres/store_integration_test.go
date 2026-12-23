package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/ledger/postgres"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

// Run with DATABASE_URL=postgres://boosters:boosters_dev_only@localhost:5439/boosters?sslmode=disable
func TestPostgresLedgerPostEndToEnd(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	store, err := postgres.New(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer store.Close()

	tenant := "t_int_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	for _, q := range []string{
		`INSERT INTO tenants (id, slug, default_currency) VALUES ($1, $1, 'EUR')`,
		`INSERT INTO accounts (id, tenant_id, owner_id, wallet_class, currency, balance_minor)
		 VALUES ($1, $2, 'p1', 'REAL', 'EUR', 10000), ($3, $2, 'HOUSE', 'REAL', 'EUR', 500000)`,
	} {
		args := []any{tenant}
		if len(q) > 100 {
			args = []any{tenant + ":p1:REAL:EUR", tenant, tenant + ":HOUSE:REAL:EUR"}
		}
		if _, err := store.Pool.Exec(ctx, q, args...); err != nil {
			t.Fatalf("seed %q: %v", q, err)
		}
	}

	svc := ledger.NewService(storage.LedgerAdapter{Store: store})
	tx := ledger.Transaction{
		TenantID: tenant, TransactionID: "pg-tx-1", IdempotencyKey: "pg-k-1", RoundID: "pg-r-1",
		Entries: []ledger.Entry{
			{AccountID: tenant + ":p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -2500, Reason: ledger.ReasonRoundStake},
			{AccountID: tenant + ":HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 2500, Reason: ledger.ReasonRoundStake},
		},
	}
	res, err := svc.Post(ctx, tx)
	if err != nil || !res.Committed {
		t.Fatalf("Post: %+v, %v", res, err)
	}
	var balance int64
	if err := store.Pool.QueryRow(ctx, `SELECT balance_minor FROM accounts WHERE id=$1`, tenant+":p1:REAL:EUR").Scan(&balance); err != nil {
		t.Fatal(err)
	}
	if balance != 7500 {
		t.Fatalf("balance = %d, want 7500", balance)
	}
	count := func(table string) int {
		var n int
		q := fmt.Sprintf(`SELECT count(*) FROM %s WHERE tenant_id=$1`, table)
		if err := store.Pool.QueryRow(ctx, q, tenant).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count("postings") != 2 || count("outbox_events") != 1 || count("idempotency_keys") != 1 {
		t.Fatalf("postings=%d outbox=%d idem=%d", count("postings"), count("outbox_events"), count("idempotency_keys"))
	}
	replay, err := svc.Post(ctx, tx)
	if err != nil || !replay.Replayed {
		t.Fatalf("replay: %+v, %v", replay, err)
	}

	// Concurrent duplicate callbacks with different idempotency keys for the same round.
	const n = 16
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := tx
			c.TransactionID = "pg-tx-concurrent"
			c.IdempotencyKey = fmt.Sprintf("pg-k-concurrent-%d", i)
			c.Entries = append([]ledger.Entry(nil), tx.Entries...)
			c.Entries[0].Amount = -100
			c.Entries[1].Amount = 100
			_, err := svc.Post(ctx, c)
			if err != nil && !errors.Is(err, ledger.ErrIdempotencyConflict) {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Post: %v", err)
	}
	if err := store.Pool.QueryRow(ctx, `SELECT balance_minor FROM accounts WHERE id=$1`, tenant+":p1:REAL:EUR").Scan(&balance); err != nil {
		t.Fatal(err)
	}
	if balance != 7400 {
		t.Fatalf("balance after concurrent duplicates = %d, want 7400", balance)
	}
	if count("postings") != 4 || count("outbox_events") != 2 {
		t.Fatalf("postings=%d outbox=%d, want 4 and 2", count("postings"), count("outbox_events"))
	}
}

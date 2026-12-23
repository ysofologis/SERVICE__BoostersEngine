package settlement_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/ledger/postgres"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

func TestPostgresSettleRoundConcurrentDuplicates(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	store, err := postgres.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tenant := "t3pg_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if _, err := store.Pool.Exec(ctx,
		`INSERT INTO tenants (id, slug, default_currency) VALUES ($1, $1, 'EUR')`, tenant); err != nil {
		t.Fatal(err)
	}
	house := tenant + ":HOUSE:REAL:EUR"
	treasury := tenant + ":TREASURY:REAL:EUR"
	playerReal := tenant + ":player:p1:REAL:EUR"
	if err := store.WithTx(ctx, func(tx storage.Tx) error {
		for _, a := range []struct {
			id, owner string
			wallet    ledger.WalletClass
			initial   int64
		}{
			{house, "HOUSE", ledger.WalletReal, 0},
			{treasury, "TREASURY", ledger.WalletReal, 1000000},
			{playerReal, "p1", ledger.WalletReal, 5000},
		} {
			acc, err := tx.GetOrCreateAccount(ctx, tenant, a.id, a.owner, a.wallet, "EUR")
			if err != nil {
				return err
			}
			if a.initial > 0 {
				acc.Balance = a.initial
				acc.Version++
				if err := tx.UpdateAccount(ctx, acc); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ls := ledger.NewService(storage.LedgerAdapter{Store: store})
	if _, err := ls.Post(ctx, ledger.Transaction{
		TenantID: tenant, TransactionID: "pg-fund", IdempotencyKey: "pg-fund-1",
		Entries: []ledger.Entry{
			{AccountID: house, Wallet: ledger.WalletReal, Currency: "EUR", Amount: 1000000, Reason: ledger.ReasonBoosterPayout},
			{AccountID: treasury, Wallet: ledger.WalletReal, Currency: "EUR", Amount: -1000000, Reason: ledger.ReasonBoosterPayout},
		},
	}); err != nil {
		t.Fatal(err)
	}

	cs := catalog.NewService(store)
	cs.Now = func() time.Time { return now }
	def, err := cs.Publish(ctx, domain.BoosterDefinition{
		TenantID: tenant, Slug: "cashback", Type: domain.TypeCashback,
		Params: domain.BoosterParams{CashbackBPS: 1000},
	})
	if err != nil {
		t.Fatal(err)
	}
	ps := campaign.NewService(store)
	ps.Now = func() time.Time { return now }
	c, err := ps.Create(ctx, domain.Campaign{
		TenantID: tenant, Name: "pg-promo", DefinitionIDs: []string{def.ID},
		BudgetMinor: 10000, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	gs := grant.NewService(store)
	gs.Now = func() time.Time { return now }
	if _, err := gs.Activate(ctx, grant.ActivateRequest{
		TenantID: tenant, Player: domain.Player{TenantID: tenant, ExternalPlayerID: "p1"},
		CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: "pg-settle-act",
		Rounds: 5, CapMinor: 5000, ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	ss := settlement.NewService(store)
	ss.Now = func() time.Time { return now }
	base := settlement.Input{
		Round: eval.Round{
			TenantID: tenant, GameID: "slots-A", RoundID: "pg-r-1", PlayerID: "p1",
			StakeMinor: 1000, PayoutMinor: 400, Wallet: ledger.WalletReal, OccurredAt: now,
		},
		Currency: "EUR", TransactionID: "pg-settle-tx", IdempotencyKey: "pg-settle-k-0",
	}
	const n = 12
	var committed, replayed, conflicted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			in := base
			in.IdempotencyKey = fmt.Sprintf("pg-settle-k-%d", i%3)
			res, err := ss.SettleRound(ctx, in)
			if errors.Is(err, ledger.ErrIdempotencyConflict) {
				conflicted.Add(1)
				return
			}
			if err != nil {
				t.Errorf("PG SettleRound: %v", err)
				return
			}
			if res.Replayed {
				replayed.Add(1)
			} else {
				committed.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if committed.Load() != 1 || committed.Load()+replayed.Load()+conflicted.Load() != n {
		t.Fatalf("committed=%d replayed=%d conflicted=%d", committed.Load(), replayed.Load(), conflicted.Load())
	}
	var bal int64
	if err := store.Pool.QueryRow(ctx, `SELECT balance_minor FROM accounts WHERE id=$1`, playerReal).Scan(&bal); err != nil {
		t.Fatal(err)
	}
	// 5000 - 1000 + 400 + 60 cashback = 4460
	if bal != 4460 {
		t.Fatalf("player REAL = %d, want 4460", bal)
	}
	var traces int
	if err := store.Pool.QueryRow(ctx,
		`SELECT count(*) FROM decision_traces WHERE tenant_id=$1 AND round_id='pg-r-1'`, tenant).Scan(&traces); err != nil {
		t.Fatal(err)
	}
	if traces != 1 {
		t.Fatalf("decision_traces = %d, want 1", traces)
	}
	var pending int
	if err := store.Pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox_events WHERE tenant_id=$1 AND published_at IS NULL`, tenant).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending == 0 {
		t.Fatal("no unpublished outbox events for relay")
	}
}

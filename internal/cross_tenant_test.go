// Package step6_test verifies cross-tenant isolation (I6) and PII redaction
// across ledger, catalog, campaigns, grants, settlement and outbox.
package step2_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

var now = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

func setupTenant(t *testing.T, s *memory.Store, tenantID string) (domain.Campaign, domain.BoosterDefinition) {
	t.Helper()
	ctx := context.Background()
	cs := catalog.NewService(s)
	cs.Now = func() time.Time { return now }
	def, err := cs.Publish(ctx, domain.BoosterDefinition{
		TenantID: tenantID, Slug: "cashback", Type: domain.TypeCashback,
		Params: domain.BoosterParams{CashbackBPS: 1000},
	})
	if err != nil {
		t.Fatal(err)
	}
	ps := campaign.NewService(s)
	ps.Now = func() time.Time { return now }
	c, err := ps.Create(ctx, domain.Campaign{
		TenantID: tenantID, Name: "promo", DefinitionIDs: []string{def.ID},
		BudgetMinor: 10000, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	gs := grant.NewService(s)
	gs.Now = func() time.Time { return now }
	if _, err := gs.Activate(ctx, grant.ActivateRequest{
		TenantID: tenantID, Player: domain.Player{TenantID: tenantID, ExternalPlayerID: "p1"},
		CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: "shared-key",
		Rounds: 5, CapMinor: 5000, ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	// Fund house and player through a balanced posting.
	house, player := tenantID+":HOUSE:REAL:EUR", tenantID+":player:p1:REAL:EUR"
	if err := s.WithTx(ctx, func(tx storage.Tx) error {
		if _, err := tx.GetOrCreateAccount(ctx, tenantID, house, "HOUSE", ledger.WalletReal, "EUR"); err != nil {
			return err
		}
		if _, err := tx.GetOrCreateAccount(ctx, tenantID, player, "p1", ledger.WalletReal, "EUR"); err != nil {
			return err
		}
		tr, err := tx.GetOrCreateAccount(ctx, tenantID, tenantID+":TREASURY:REAL:EUR", "TREASURY", ledger.WalletReal, "EUR")
		if err != nil {
			return err
		}
		tr.Balance = 200000
		tr.Version++
		return tx.UpdateAccount(ctx, tr)
	}); err != nil {
		t.Fatal(err)
	}
	ls := ledger.NewService(storage.LedgerAdapter{Store: s})
	post := func(credit, debit string, amount int64) {
		t.Helper()
		if _, err := ls.Post(ctx, ledger.Transaction{
			TenantID: tenantID, TransactionID: "seed-" + credit, IdempotencyKey: "seed-k-" + credit,
			Entries: []ledger.Entry{
				{AccountID: credit, Wallet: ledger.WalletReal, Currency: "EUR", Amount: amount, Reason: ledger.ReasonBoosterPayout},
				{AccountID: debit, Wallet: ledger.WalletReal, Currency: "EUR", Amount: -amount, Reason: ledger.ReasonBoosterPayout},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	post(house, tenantID+":TREASURY:REAL:EUR", 100000)
	post(player, tenantID+":TREASURY:REAL:EUR", 5000)
	return c, def
}

func TestTenantIsolationAndOutboxPIIRedaction(t *testing.T) {
	s := memory.New()
	cA, defA := setupTenant(t, s, "tA")
	cB, defB := setupTenant(t, s, "tB")
	if cA.ID == cB.ID || defA.ID == defB.ID {
		t.Fatal("tenant-qualified IDs collided")
	}
	ss := settlement.NewService(s)
	ss.Now = func() time.Time { return now }
	input := func(tenantID string) settlement.Input {
		return settlement.Input{
			Round: eval.Round{
				TenantID: tenantID, GameID: "slots-A", RoundID: "shared-round", PlayerID: "p1",
				StakeMinor: 1000, PayoutMinor: 400, Wallet: ledger.WalletReal, OccurredAt: now,
			},
			Currency: "EUR", TransactionID: "shared-tx", IdempotencyKey: "shared-idem",
		}
	}
	if _, err := ss.SettleRound(context.Background(), input("tA")); err != nil {
		t.Fatalf("tA settle: %v", err)
	}
	if _, err := ss.SettleRound(context.Background(), input("tB")); err != nil {
		t.Fatalf("tB settle (same keys in another tenant): %v", err)
	}
	for _, tenantID := range []string{"tA", "tB"} {
		if _, _, err := ss.GetDecisionTrace(context.Background(), tenantID, "shared-round"); err != nil {
			t.Fatalf("%s trace: %v", tenantID, err)
		}
	}
	if _, _, err := ss.GetDecisionTrace(context.Background(), "tC", "shared-round"); err == nil {
		t.Fatal("tC read another tenant's trace")
	}
	if err := ledger.CheckConservation(s.Postings()); err != nil {
		t.Fatalf("I1 violated: %v", err)
	}
	if err := ledger.CheckSolvency(s.Accounts()); err != nil {
		t.Fatalf("I2 violated: %v", err)
	}
	// Outbox events must never contain raw player IDs or account IDs.
	events := s.Events()
	if len(events) == 0 {
		t.Fatal("no outbox events")
	}
	for _, ev := range events {
		if strings.Contains(string(ev.Payload), "player:p1") ||
			strings.Contains(string(ev.Payload), `"player_id":"p1"`) {
			t.Fatalf("PII leaked in %s payload: %s", ev.EventType, string(ev.Payload))
		}
	}
	grantsA, _ := grant.NewService(s).List(context.Background(), "tA", "p1")
	grantsB, _ := grant.NewService(s).List(context.Background(), "tB", "p1")
	if len(grantsA) != 1 || len(grantsB) != 1 || grantsA[0].ID == grantsB[0].ID {
		t.Fatalf("grant isolation failed: %+v / %+v", grantsA, grantsB)
	}
}

package settlement_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

var now = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

type fixture struct {
	store      *memory.Store
	settlement *settlement.Service
	defs       []domain.BoosterDefinition
	campaign   domain.Campaign
	house      string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	s := memory.New()
	ctx := context.Background()
	tenant := "t1"

	// Fund the HOUSE from a TREASURY account through a balanced ledger posting.
	house := tenant + ":HOUSE:REAL:EUR"
	treasury := tenant + ":TREASURY:REAL:EUR"
	if err := s.WithTx(ctx, func(tx storage.Tx) error {
		if _, err := tx.GetOrCreateAccount(ctx, tenant, house, "HOUSE", ledger.WalletReal, "EUR"); err != nil {
			return err
		}
		tr, err := tx.GetOrCreateAccount(ctx, tenant, treasury, "TREASURY", ledger.WalletReal, "EUR")
		if err != nil {
			return err
		}
		// Genesis mint: the closed system's root of money creation.
		tr.Balance = 1000000
		tr.Version++
		if err := tx.UpdateAccount(ctx, tr); err != nil {
			return err
		}
		playerReal := tenant + ":player:p1:REAL:EUR"
		pl, err := tx.GetOrCreateAccount(ctx, tenant, playerReal, "p1", ledger.WalletReal, "EUR")
		if err != nil {
			return err
		}
		pl.Balance = 5000
		pl.Version++
		return tx.UpdateAccount(ctx, pl)
	}); err != nil {
		t.Fatal(err)
	}
	ls := ledger.NewService(storage.LedgerAdapter{Store: s})
	if _, err := ls.Post(ctx, ledger.Transaction{
		TenantID: tenant, TransactionID: "fund-house", IdempotencyKey: "fund-house-1",
		Entries: []ledger.Entry{
			{AccountID: house, Wallet: ledger.WalletReal, Currency: "EUR", Amount: 1000000, Reason: ledger.ReasonBoosterPayout},
			{AccountID: treasury, Wallet: ledger.WalletReal, Currency: "EUR", Amount: -1000000, Reason: ledger.ReasonBoosterPayout},
		},
	}); err != nil {
		t.Fatal(err)
	}

	cs := catalog.NewService(s)
	cs.Now = func() time.Time { return now }
	d1, err := cs.Publish(ctx, domain.BoosterDefinition{
		TenantID: tenant, Slug: "cashback", Type: domain.TypeCashback,
		Params: domain.BoosterParams{CashbackBPS: 1000}, Priority: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	d2, err := cs.Publish(ctx, domain.BoosterDefinition{
		TenantID: tenant, Slug: "rebate", Type: domain.TypeWagerRebate,
		Params: domain.BoosterParams{RebateBPS: 500}, Priority: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	ps := campaign.NewService(s)
	ps.Now = func() time.Time { return now }
	c, err := ps.Create(ctx, domain.Campaign{
		TenantID: tenant, Name: "promo", DefinitionIDs: []string{d1.ID, d2.ID},
		BudgetMinor: 10000, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	gs := grant.NewService(s)
	gs.Now = func() time.Time { return now }
	for _, d := range []domain.BoosterDefinition{d1, d2} {
		if _, err := gs.Activate(ctx, grant.ActivateRequest{
			TenantID: tenant, Player: domain.Player{TenantID: tenant, ExternalPlayerID: "p1"},
			CampaignID: c.ID, DefinitionID: d.ID, ActivationKey: "act-" + d.Slug,
			Rounds: 5, CapMinor: 5000, ExpiresAt: now.Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
	}
	ss := settlement.NewService(s)
	ss.Now = func() time.Time { return now }
	return &fixture{store: s, settlement: ss, defs: []domain.BoosterDefinition{d1, d2}, campaign: c, house: house}
}

func balance(s *memory.Store, id string) int64 {
	for _, a := range s.Accounts() {
		if a.ID == id {
			return a.Balance
		}
	}
	return -1
}

func roundInput(txID, key string) settlement.Input {
	return settlement.Input{
		Round: eval.Round{
			TenantID: "t1", GameID: "slots-A", RoundID: "r-1", PlayerID: "p1",
			StakeMinor: 1000, PayoutMinor: 400, Wallet: ledger.WalletReal, OccurredAt: now,
		},
		Currency: "EUR", TransactionID: txID, IdempotencyKey: key,
	}
}

func TestSettleRoundEndToEnd(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	res, err := f.settlement.SettleRound(ctx, roundInput("tx-1", "k-1"))
	if err != nil {
		t.Fatalf("SettleRound: %v", err)
	}
	// Base: -1000 +400 = -600 REAL. Cashback 10% of net loss 600 = 60 REAL.
	// Wager rebate 5% of stake 1000 = 50 BONUS. Total adjustment = 110.
	if res.Trace.TotalAdjustmentMinor != 110 || res.Replayed || len(res.Trace.Applied) != 2 {
		t.Fatalf("trace = %+v", res.Trace)
	}
	if got := balance(f.store, "t1:player:p1:REAL:EUR"); got != 4460 {
		t.Fatalf("player REAL = %d, want 4460", got)
	}
	if got := balance(f.store, "t1:player:p1:BONUS:EUR"); got != 50 {
		t.Fatalf("player BONUS = %d, want 50", got)
	}
	if got := balance(f.store, f.house); got != 1000490 {
		t.Fatalf("house = %d, want 1000490", got)
	}
	if err := ledger.CheckConservation(f.store.Postings()); err != nil {
		t.Fatalf("I1 violated: %v", err)
	}
	if err := ledger.CheckSolvency(f.store.Accounts()); err != nil {
		t.Fatalf("I2 violated: %v", err)
	}
	_, decision, err := f.settlement.GetDecisionTrace(ctx, "t1", "r-1")
	if err != nil {
		t.Fatalf("GetDecisionTrace: %v", err)
	}
	var decoded eval.DecisionTrace
	if err := json.Unmarshal(decision, &decoded); err != nil || decoded.TraceHash != res.Trace.TraceHash {
		t.Fatalf("stored trace mismatch: %v", err)
	}
	// Outbox events: 2 funding + 2 grants + 2 applied + 1 round.settled + 1 decision.trace
	seen := map[string]int{}
	for _, ev := range f.store.Events() {
		seen[ev.EventType]++
	}
	if seen["round.settled"] != 1 || seen["decision.trace"] != 1 || seen["booster.applied"] != 2 {
		t.Fatalf("outbox events = %+v", seen)
	}
	// Grants consumed one round each.
	grants, _ := grant.NewService(f.store).List(ctx, "t1", "p1")
	for _, g := range grants {
		if g.RemainingRounds != 4 {
			t.Fatalf("grant %s remaining rounds = %d, want 4", g.ID, g.RemainingRounds)
		}
	}
}

func TestSettleRoundConcurrentDuplicateCallbacks(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	const n = 16
	var committed, replayed, conflicted atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			in := roundInput("tx-dup", fmt.Sprintf("k-dup-%d", i%2))
			res, err := f.settlement.SettleRound(ctx, in)
			if errors.Is(err, ledger.ErrIdempotencyConflict) {
				conflicted.Add(1)
				return
			}
			if err != nil {
				errCh <- err
				return
			}
			if !res.Replayed {
				committed.Add(1)
			} else {
				replayed.Add(1)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent SettleRound: %v", err)
	}
	if committed.Load() != 1 || committed.Load()+replayed.Load()+conflicted.Load() != n {
		t.Fatalf("committed=%d replayed=%d conflicted=%d", committed.Load(), replayed.Load(), conflicted.Load())
	}
	if got := balance(f.store, "t1:player:p1:REAL:EUR"); got != 4460 {
		t.Fatalf("player REAL = %d, want 4460 (applied once)", got)
	}
	if err := ledger.CheckConservation(f.store.Postings()); err != nil {
		t.Fatalf("I1 violated: %v", err)
	}
}

func TestSettleRoundRespectsGrantCapAndRG(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	in := roundInput("tx-cap", "k-cap")
	in.RG = eval.RGContext{SelfExcluded: true}
	res, err := f.settlement.SettleRound(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if res.Trace.TotalAdjustmentMinor != 0 || len(res.Trace.Applied) != 0 {
		t.Fatalf("RG limit did not block boosters: %+v", res.Trace)
	}
	if got := balance(f.store, "t1:player:p1:REAL:EUR"); got != 4400 {
		t.Fatalf("player REAL = %d, want 4400 (base payout only)", got)
	}
}

func TestSettleRoundRollsBackOnInsufficientHouseFunds(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	// Drain house via a balanced transfer to treasury.
	ls := ledger.NewService(storage.LedgerAdapter{Store: f.store})
	if _, err := ls.Post(ctx, ledger.Transaction{
		TenantID: "t1", TransactionID: "drain", IdempotencyKey: "drain-1",
		Entries: []ledger.Entry{
			{AccountID: f.house, Wallet: ledger.WalletReal, Currency: "EUR", Amount: -999700, Reason: ledger.ReasonBoosterPayout},
			{AccountID: "t1:TREASURY:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 999700, Reason: ledger.ReasonBoosterPayout},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// House has 300; a losing round for the house (stake 100, payout 1000)
	// plus booster adjustments exceeds it.
	in := roundInput("tx-fail", "k-fail")
	in.StakeMinor = 100
	in.PayoutMinor = 1000
	_, err := f.settlement.SettleRound(ctx, in)
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
	if _, _, err := f.settlement.GetDecisionTrace(ctx, "t1", "r-1"); !errors.Is(err, storage.ErrTraceNotFound) {
		t.Fatalf("decision trace survived rollback: %v", err)
	}
	grants, _ := grant.NewService(f.store).List(ctx, "t1", "p1")
	for _, g := range grants {
		if g.RemainingRounds != 5 {
			t.Fatalf("grant %s consumed on rollback", g.ID)
		}
	}
}

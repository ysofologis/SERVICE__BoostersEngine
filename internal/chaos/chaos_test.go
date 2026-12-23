// Package chaos contains fault-injection tests for crash/broker-outage recovery.
package chaos_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/relay"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

var now = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

type flakyPublisher struct {
	mu     sync.Mutex
	fail   bool
	events []outbox.Event
}

func (p *flakyPublisher) Publish(_ context.Context, ev outbox.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return errors.New("injected broker outage")
	}
	p.events = append(p.events, ev)
	return nil
}

func (p *flakyPublisher) SetFail(fail bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail = fail
}

func setup(t *testing.T) (*memory.Store, *settlement.Service) {
	t.Helper()
	s := memory.New()
	ctx := context.Background()
	tenant := "chaos"
	if err := s.WithTx(ctx, func(tx storage.Tx) error {
		for _, a := range []struct {
			id, owner string
			bal       int64
		}{
			{tenant + ":HOUSE:REAL:EUR", "HOUSE", 500000},
			{tenant + ":player:p1:REAL:EUR", "p1", 10000},
		} {
			acc, err := tx.GetOrCreateAccount(ctx, tenant, a.id, a.owner, ledger.WalletReal, "EUR")
			if err != nil {
				return err
			}
			acc.Balance = a.bal
			acc.Version++
			if err := tx.UpdateAccount(ctx, acc); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cs := catalog.NewService(s)
	cs.Now = func() time.Time { return now }
	def, err := cs.Publish(ctx, domain.BoosterDefinition{
		TenantID: tenant, Slug: "cb", Type: domain.TypeCashback,
		Params: domain.BoosterParams{CashbackBPS: 1000},
	})
	if err != nil {
		t.Fatal(err)
	}
	ps := campaign.NewService(s)
	ps.Now = func() time.Time { return now }
	c, err := ps.Create(ctx, domain.Campaign{
		TenantID: tenant, Name: "c", DefinitionIDs: []string{def.ID},
		BudgetMinor: 100000, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	gs := grant.NewService(s)
	gs.Now = func() time.Time { return now }
	if _, err := gs.Activate(ctx, grant.ActivateRequest{
		TenantID: tenant, Player: domain.Player{TenantID: tenant, ExternalPlayerID: "p1"},
		CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: "k1",
		Rounds: 10, CapMinor: 5000, ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	ss := settlement.NewService(s)
	ss.Now = func() time.Time { return now }
	return s, ss
}

func roundInput(i int) settlement.Input {
	return settlement.Input{
		Round: eval.Round{
			TenantID: "chaos", GameID: "slots-A", RoundID: "r" + string(rune('0'+i)), PlayerID: "p1",
			StakeMinor: 1000, PayoutMinor: 400, Wallet: ledger.WalletReal, OccurredAt: now,
		},
		Currency: "EUR", TransactionID: "tx" + string(rune('0'+i)), IdempotencyKey: "k" + string(rune('0'+i)),
	}
}

// Fault injection: broker outage after commit must leave no published events;
// recovery drains the outbox without duplicating or losing committed state.
func TestBrokerOutageAndRecovery(t *testing.T) {
	s, ss := setup(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if _, err := ss.SettleRound(ctx, roundInput(i)); err != nil {
			t.Fatalf("settle %d: %v", i, err)
		}
	}
	pub := &flakyPublisher{fail: true}
	r := relay.New(s, pub)
	if _, err := r.RunOnce(ctx); err == nil {
		t.Fatal("expected injected broker outage error")
	}
	if len(pub.events) != 0 {
		t.Fatalf("published during outage: %d", len(pub.events))
	}
	pending := 0
	for _, ev := range s.Events() {
		if ev.EventType == "round.settled" || ev.EventType == "decision.trace" {
			pending++
		}
	}
	if pending != 6 {
		t.Fatalf("outbox lost committed events: %d, want 6", pending)
	}
	pub.SetFail(false)
	n, err := r.RunOnce(ctx)
	if err != nil || n != len(s.Events()) {
		t.Fatalf("recovery: published=%d total=%d err=%v", n, len(s.Events()), err)
	}
	if again, err := r.RunOnce(ctx); err != nil || again != 0 {
		t.Fatalf("duplicate relay on replay: %d, %v", again, err)
	}
	if err := ledger.CheckConservation(s.Postings()); err != nil {
		t.Fatalf("I1 violated: %v", err)
	}
	if err := ledger.CheckSolvency(s.Accounts()); err != nil {
		t.Fatalf("I2 violated: %v", err)
	}
}

// Fault injection: cancelling a settlement inside WithTx must roll back all
// postings, grants, traces and outbox events atomically.
type cancellingStore struct {
	inner storage.Store
}

type cancellingTx struct{ storage.Tx }

func (t cancellingTx) InsertPostings(context.Context, []ledger.Posting) error {
	return context.Canceled // injected failure after account updates, before commit
}

func (c cancellingStore) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	return c.inner.WithTx(ctx, func(tx storage.Tx) error {
		return fn(cancellingTx{Tx: tx})
	})
}

func TestCancelledCommitRollsBackAtomically(t *testing.T) {
	s, ss := setup(t)
	beforePostings := len(s.Postings())
	beforeEvents := len(s.Events())
	_, err := settlement.NewService(cancellingStore{inner: s}).SettleRound(context.Background(), roundInput(0))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if len(s.Postings()) != beforePostings || len(s.Events()) != beforeEvents {
		t.Fatal("partial state survived cancelled commit")
	}
	if _, _, err := ss.GetDecisionTrace(context.Background(), "chaos", "r0"); !errors.Is(err, storage.ErrTraceNotFound) {
		t.Fatalf("trace survived rollback: %v", err)
	}
}

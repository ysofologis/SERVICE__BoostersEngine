package step2_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
)

var testNow = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

type env struct {
	store    *memory.Store
	catalog  *catalog.Service
	campaign *campaign.Service
	grant    *grant.Service
}

func newEnv() *env {
	s := memory.New()
	cs := catalog.NewService(s)
	cs.Now = func() time.Time { return testNow }
	ps := campaign.NewService(s)
	ps.Now = func() time.Time { return testNow }
	gs := grant.NewService(s)
	gs.Now = func() time.Time { return testNow }
	return &env{store: s, catalog: cs, campaign: ps, grant: gs}
}

func multiplierDef(tenant, slug string, bps int64) domain.BoosterDefinition {
	return domain.BoosterDefinition{
		TenantID: tenant, Slug: slug, Type: domain.TypeWinMultiplier,
		Params:      domain.BoosterParams{MultiplierBPS: bps, PayoutCapMinor: 50000},
		Eligibility: domain.Eligibility{MinBetMinor: 100},
	}
}

func countEvents(s *memory.Store, eventType string) int {
	n := 0
	for _, ev := range s.Events() {
		if ev.EventType == eventType {
			n++
		}
	}
	return n
}

func TestCatalogVersioningImmutabilityAndRetirement(t *testing.T) {
	e := newEnv()
	ctx := context.Background()
	d1, err := e.catalog.Publish(ctx, multiplierDef("t1", "triple", 30000))
	if err != nil || d1.Version != 1 || d1.Status != domain.DefinitionPublished {
		t.Fatalf("publish v1: %+v, %v", d1, err)
	}
	d2Input := multiplierDef("t1", "triple", 40000)
	d2, err := e.catalog.Publish(ctx, d2Input)
	if err != nil || d2.Version != 2 || d2.ID == d1.ID {
		t.Fatalf("publish v2: %+v, %v", d2, err)
	}
	old, err := e.catalog.Get(ctx, "t1", "triple", 1)
	if err != nil || old.Params.MultiplierBPS != 30000 {
		t.Fatalf("v1 mutated: %+v, %v", old, err)
	}
	if _, err := e.catalog.Publish(ctx, domain.BoosterDefinition{
		TenantID: "t1", Slug: "triple", Version: 2,
		Type:   domain.TypeWinMultiplier,
		Params: domain.BoosterParams{MultiplierBPS: 50000},
	}); !errors.Is(err, catalog.ErrVersionMismatch) {
		t.Fatalf("expected ErrVersionMismatch, got %v", err)
	}
	if err := e.catalog.Retire(ctx, "t1", d1.ID); err != nil {
		t.Fatalf("retire: %v", err)
	}
	retired, _ := e.catalog.Get(ctx, "t1", "triple", 1)
	if retired.Status != domain.DefinitionRetired {
		t.Fatalf("status = %s", retired.Status)
	}
	if countEvents(e.store, "booster.definition_published") != 2 ||
		countEvents(e.store, "booster.definition_retired") != 1 {
		t.Fatal("outbox events missing for catalog lifecycle")
	}
}

func TestCampaignLifecycleAndBudget(t *testing.T) {
	e := newEnv()
	ctx := context.Background()
	def, err := e.catalog.Publish(ctx, multiplierDef("t1", "double", 20000))
	if err != nil {
		t.Fatal(err)
	}
	c, err := e.campaign.Create(ctx, domain.Campaign{
		TenantID: "t1", Name: "promo", DefinitionIDs: []string{def.ID},
		BudgetMinor: 1000, StartsAt: testNow.Add(-time.Hour), EndsAt: testNow.Add(time.Hour),
	}, false)
	if err != nil || c.Status != domain.CampaignDraft {
		t.Fatalf("create draft: %+v, %v", c, err)
	}
	c, err = e.campaign.Activate(ctx, "t1", c.ID)
	if err != nil || c.Status != domain.CampaignActive {
		t.Fatalf("activate: %+v, %v", c, err)
	}
	if err := e.campaign.Reserve(ctx, "t1", c.ID, 600); err != nil {
		t.Fatal(err)
	}
	if err := e.campaign.Reserve(ctx, "t1", c.ID, 400); err != nil {
		t.Fatal(err)
	}
	got, _ := e.campaign.Get(ctx, "t1", c.ID)
	if got.SpentMinor != 1000 || got.Status != domain.CampaignBudgetExhausted {
		t.Fatalf("campaign = %+v", got)
	}
	if err := e.campaign.Reserve(ctx, "t1", c.ID, 1); !errors.Is(err, domain.ErrBudgetExhausted) {
		t.Fatalf("expected ErrBudgetExhausted, got %v", err)
	}
	if countEvents(e.store, "campaign.budget_exhausted") != 1 {
		t.Fatalf("budget_exhausted events = %d, want 1", countEvents(e.store, "campaign.budget_exhausted"))
	}
}

func TestGrantActivationIdempotencyTargetingAndRevocation(t *testing.T) {
	e := newEnv()
	ctx := context.Background()
	def, err := e.catalog.Publish(ctx, multiplierDef("t1", "boost", 30000))
	if err != nil {
		t.Fatal(err)
	}
	c, err := e.campaign.Create(ctx, domain.Campaign{
		TenantID: "t1", Name: "vip", DefinitionIDs: []string{def.ID},
		Targeting:   domain.Targeting{VIPMin: 2, Countries: []string{"GR"}},
		BudgetMinor: 1000, StartsAt: testNow.Add(-time.Hour), EndsAt: testNow.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	req := grant.ActivateRequest{
		TenantID: "t1", Player: domain.Player{TenantID: "t1", ExternalPlayerID: "p1", VIPTier: 3, Country: "GR"},
		CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: "act-1",
		Rounds: 5, CapMinor: 400, ExpiresAt: testNow.Add(24 * time.Hour),
	}
	g1, err := e.grant.Activate(ctx, req)
	if err != nil || g1.State != domain.GrantActive || g1.DefinitionVersion != 1 {
		t.Fatalf("activate: %+v, %v", g1, err)
	}
	gReplay, err := e.grant.Activate(ctx, req)
	if err != nil || gReplay.ID != g1.ID {
		t.Fatalf("idempotent replay: %+v, %v", gReplay, err)
	}
	conflict := req
	conflict.CapMinor = 500
	if _, err := e.grant.Activate(ctx, conflict); !errors.Is(err, domain.ErrActivationConflict) {
		t.Fatalf("expected ErrActivationConflict, got %v", err)
	}
	ineligible := req
	ineligible.ActivationKey = "act-2"
	ineligible.Player.Country = "MT"
	if _, err := e.grant.Activate(ctx, ineligible); !errors.Is(err, domain.ErrNotEligible) {
		t.Fatalf("expected ErrNotEligible, got %v", err)
	}
	// Budget 1000 - 400 = 600 left; a 700 cap cannot be activated.
	tooBig := req
	tooBig.ActivationKey = "act-3"
	tooBig.CapMinor = 700
	if _, err := e.grant.Activate(ctx, tooBig); !errors.Is(err, domain.ErrBudgetExhausted) {
		t.Fatalf("expected ErrBudgetExhausted, got %v", err)
	}
	if err := e.grant.Revoke(ctx, "t1", g1.ID, "suspected abuse"); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := e.grant.Revoke(ctx, "t1", g1.ID, "again"); !errors.Is(err, domain.ErrIllegalTransition) {
		t.Fatalf("expected ErrIllegalTransition, got %v", err)
	}
	grants, err := e.grant.List(ctx, "t1", "p1")
	if err != nil || len(grants) != 1 || grants[0].State != domain.GrantRevoked {
		t.Fatalf("grant list: %+v, %v", grants, err)
	}
}

func TestConcurrentGrantActivationDoesNotOversellBudget(t *testing.T) {
	e := newEnv()
	ctx := context.Background()
	def, err := e.catalog.Publish(ctx, multiplierDef("t1", "cap", 20000))
	if err != nil {
		t.Fatal(err)
	}
	c, err := e.campaign.Create(ctx, domain.Campaign{
		TenantID: "t1", Name: "contention", DefinitionIDs: []string{def.ID},
		BudgetMinor: 500, StartsAt: testNow.Add(-time.Hour), EndsAt: testNow.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	const n = 32
	var ok atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := e.grant.Activate(ctx, grant.ActivateRequest{
				TenantID:   "t1",
				Player:     domain.Player{TenantID: "t1", ExternalPlayerID: fmt.Sprintf("p%d", i), VIPTier: 1},
				CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: fmt.Sprintf("k-%d", i),
				Rounds: 1, CapMinor: 100, ExpiresAt: testNow.Add(time.Hour),
			})
			if err == nil {
				ok.Add(1)
			} else if !errors.Is(err, domain.ErrBudgetExhausted) {
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	got, _ := e.campaign.Get(ctx, "t1", c.ID)
	if ok.Load() != 5 || got.SpentMinor != 500 || got.Status != domain.CampaignBudgetExhausted {
		t.Fatalf("activated=%d campaign=%+v, want 5 and spent=500", ok.Load(), got)
	}
	grants, _ := e.grant.List(ctx, "t1", "")
	if len(grants) != 5 {
		t.Fatalf("grants = %d, want 5", len(grants))
	}
	if countEvents(e.store, "campaign.budget_exhausted") != 1 {
		t.Fatalf("budget_exhausted events = %d, want 1", countEvents(e.store, "campaign.budget_exhausted"))
	}
}

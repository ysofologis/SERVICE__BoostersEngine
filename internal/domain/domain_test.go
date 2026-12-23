package domain_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
)

func TestDefinitionValidation(t *testing.T) {
	valid := domain.BoosterDefinition{
		TenantID: "t1", Slug: "triple", Version: 1,
		Type:        domain.TypeWinMultiplier,
		Params:      domain.BoosterParams{MultiplierBPS: 30000, PayoutCapMinor: 50000},
		Eligibility: domain.Eligibility{MinBetMinor: 100},
		CostMinor:   200,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid definition rejected: %v", err)
	}
	if id := valid.DeterministicID(); id != "t1:def:triple:v1" {
		t.Fatalf("DeterministicID = %q", id)
	}
	bad := valid
	bad.Params.MultiplierBPS = 5000
	if err := bad.Validate(); !errors.Is(err, domain.ErrInvalidDefinition) {
		t.Fatalf("expected invalid multiplier, got %v", err)
	}
	bad = valid
	bad.Params = domain.BoosterParams{CashbackBPS: 20000}
	bad.Type = domain.TypeCashback
	if err := bad.Validate(); !errors.Is(err, domain.ErrInvalidDefinition) {
		t.Fatalf("expected invalid cashback, got %v", err)
	}
	bad = valid
	bad.Eligibility.MaxBetMinor = 50
	if err := bad.Validate(); !errors.Is(err, domain.ErrInvalidDefinition) {
		t.Fatalf("expected invalid eligibility, got %v", err)
	}
}

func TestGrantStateMachine(t *testing.T) {
	if !domain.CanTransitionGrant(domain.GrantPending, domain.GrantActive) ||
		!domain.CanTransitionGrant(domain.GrantActive, domain.GrantRevoked) {
		t.Fatal("expected legal transitions")
	}
	for _, from := range []domain.GrantState{domain.GrantExhausted, domain.GrantExpired, domain.GrantCanceled, domain.GrantRevoked} {
		if domain.CanTransitionGrant(from, domain.GrantActive) {
			t.Fatalf("terminal state %s allowed transition to ACTIVE", from)
		}
	}
	g := domain.BoosterGrant{State: domain.GrantActive, RemainingRounds: 2, CapMinor: 1000,
		ExpiresAt: time.Now().Add(time.Hour)}
	if err := g.CheckUsable(time.Now()); err != nil {
		t.Fatalf("active grant unusable: %v", err)
	}
	g.SpentMinor = 1000
	if err := g.CheckUsable(time.Now()); !errors.Is(err, domain.ErrGrantExhausted) {
		t.Fatalf("expected ErrGrantExhausted, got %v", err)
	}
	g.SpentMinor = 0
	if err := g.CheckUsable(g.ExpiresAt); !errors.Is(err, domain.ErrGrantExpired) {
		t.Fatalf("expected ErrGrantExpired, got %v", err)
	}
}

func TestCampaignReserveAndTargeting(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	c := domain.Campaign{
		Status: domain.CampaignActive, BudgetMinor: 1000,
		StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}
	if err := c.Reserve(600, now); err != nil || c.SpentMinor != 600 || c.Status != domain.CampaignActive {
		t.Fatalf("first reserve: %+v %v", c, err)
	}
	if err := c.Reserve(400, now); err != nil || c.SpentMinor != 1000 || c.Status != domain.CampaignBudgetExhausted {
		t.Fatalf("exact budget reserve: %+v %v", c, err)
	}
	if err := c.Reserve(1, now); !errors.Is(err, domain.ErrBudgetExhausted) {
		t.Fatalf("expected ErrBudgetExhausted, got %v", err)
	}
	p := domain.Player{VIPTier: 3, Country: "GR"}
	if err := p.Matches(domain.Targeting{VIPMin: 2, Countries: []string{"GR"}}); err != nil {
		t.Fatalf("expected eligible player: %v", err)
	}
	if err := p.Matches(domain.Targeting{VIPMin: 4}); !errors.Is(err, domain.ErrNotEligible) {
		t.Fatalf("expected ineligible VIP: %v", err)
	}
	if err := p.Matches(domain.Targeting{Countries: []string{"MT"}}); !errors.Is(err, domain.ErrNotEligible) {
		t.Fatalf("expected ineligible country: %v", err)
	}
}

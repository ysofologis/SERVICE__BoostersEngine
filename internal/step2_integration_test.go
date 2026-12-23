package step2_test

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
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger/postgres"
)

// Run with DATABASE_URL pointing at a live PostgreSQL instance with 001 and 002 applied.
func TestPostgresStep2BudgetContention(t *testing.T) {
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
	tenant := "t2int_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if _, err := store.Pool.Exec(ctx,
		`INSERT INTO tenants (id, slug, default_currency) VALUES ($1, $1, 'EUR')`, tenant); err != nil {
		t.Fatal(err)
	}

	cs := catalog.NewService(store)
	cs.Now = func() time.Time { return testNow }
	def, err := cs.Publish(ctx, multiplierDef(tenant, "pgboost", 25000))
	if err != nil {
		t.Fatalf("publish definition: %v", err)
	}
	ps := campaign.NewService(store)
	ps.Now = func() time.Time { return testNow }
	c, err := ps.Create(ctx, domain.Campaign{
		TenantID: tenant, Name: "pg-contention", DefinitionIDs: []string{def.ID},
		BudgetMinor: 500, StartsAt: testNow.Add(-time.Hour), EndsAt: testNow.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	gs := grant.NewService(store)
	gs.Now = func() time.Time { return testNow }
	const n = 24
	var ok atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := gs.Activate(ctx, grant.ActivateRequest{
				TenantID:   tenant,
				Player:     domain.Player{TenantID: tenant, ExternalPlayerID: fmt.Sprintf("p%d", i)},
				CampaignID: c.ID, DefinitionID: def.ID,
				ActivationKey: fmt.Sprintf("pg-act-%d", i),
				Rounds:        1, CapMinor: 100, ExpiresAt: testNow.Add(time.Hour),
			})
			if err == nil {
				ok.Add(1)
			} else if !errors.Is(err, domain.ErrBudgetExhausted) {
				t.Errorf("unexpected activation error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	got, err := ps.Get(ctx, tenant, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ok.Load() != 5 || got.SpentMinor != 500 || got.Status != domain.CampaignBudgetExhausted {
		t.Fatalf("activated=%d campaign=%+v, want 5 and spent=500", ok.Load(), got)
	}
	list, err := gs.List(ctx, tenant, "")
	if err != nil || len(list) != 5 {
		t.Fatalf("grants=%d err=%v, want 5", len(list), err)
	}
	// Idempotent replay of an actually-created grant against PostgreSQL,
	// even after the campaign budget is exhausted.
	chosen := list[0]
	req := grant.ActivateRequest{
		TenantID: tenant, Player: domain.Player{TenantID: tenant, ExternalPlayerID: chosen.PlayerID},
		CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: chosen.ActivationKey,
		Rounds: chosen.RemainingRounds, CapMinor: chosen.CapMinor, ExpiresAt: chosen.ExpiresAt,
	}
	replay, err := gs.Activate(ctx, req)
	if err != nil || replay.ID != chosen.ID {
		t.Fatalf("replay on PG: %+v, %v", replay, err)
	}
	conflict := req
	conflict.CapMinor = chosen.CapMinor + 100
	if _, err := gs.Activate(ctx, conflict); !errors.Is(err, domain.ErrActivationConflict) {
		t.Fatalf("expected ErrActivationConflict on PG, got %v", err)
	}
}

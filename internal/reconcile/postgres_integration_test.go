package reconcile_test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/ledger/postgres"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/reconcile"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/sink"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func TestPostgresClickHouseReconciliationZeroDrift(t *testing.T) {
	pgURL := os.Getenv("DATABASE_URL")
	chURL := os.Getenv("CLICKHOUSE_URL")
	if pgURL == "" || chURL == "" {
		t.Skip("DATABASE_URL and CLICKHOUSE_URL required")
	}
	ctx := context.Background()
	store, err := postgres.New(ctx, pgURL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tenant := "rpg_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	if _, err := store.Pool.Exec(ctx,
		`INSERT INTO tenants (id, slug, default_currency) VALUES ($1, $1, 'EUR')`, tenant); err != nil {
		t.Fatal(err)
	}
	house, treasury, player := tenant+":HOUSE:REAL:EUR", tenant+":TREASURY:REAL:EUR", tenant+":player:p1:REAL:EUR"
	if err := store.WithTx(ctx, func(tx storage.Tx) error {
		for _, a := range []struct {
			id, owner string
			bal       int64
		}{
			{house, "HOUSE", 0}, {treasury, "TREASURY", 1000000}, {player, "p1", 5000},
		} {
			acc, err := tx.GetOrCreateAccount(ctx, tenant, a.id, a.owner, ledger.WalletReal, "EUR")
			if err != nil {
				return err
			}
			if a.bal > 0 {
				acc.Balance = a.bal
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
		TenantID: tenant, TransactionID: "rpg-fund", IdempotencyKey: "rpg-fund-1",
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
		TenantID: tenant, Name: "rpg", DefinitionIDs: []string{def.ID},
		BudgetMinor: 10000, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour),
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	gs := grant.NewService(store)
	gs.Now = func() time.Time { return now }
	if _, err := gs.Activate(ctx, grant.ActivateRequest{
		TenantID: tenant, Player: domain.Player{TenantID: tenant, ExternalPlayerID: "p1"},
		CampaignID: c.ID, DefinitionID: def.ID, ActivationKey: "rpg-act",
		Rounds: 5, CapMinor: 5000, ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	ss := settlement.NewService(store)
	ss.Now = func() time.Time { return now }
	if _, err := ss.SettleRound(ctx, settlement.Input{
		Round: eval.Round{
			TenantID: tenant, GameID: "slots-A", RoundID: "rpg-r1", PlayerID: "p1",
			StakeMinor: 1000, PayoutMinor: 400, Wallet: ledger.WalletReal, OccurredAt: now,
		},
		Currency: "EUR", TransactionID: "rpg-tx1", IdempotencyKey: "rpg-k1",
	}); err != nil {
		t.Fatal(err)
	}

	// Project this tenant's outbox rows into ClickHouse through the real sink.
	rows, err := store.Pool.Query(ctx,
		`SELECT event_id, tenant_id, occurred_at, schema_version, aggregate_type,
                aggregate_id, event_type, payload FROM outbox_events
         WHERE tenant_id=$1 ORDER BY occurred_at`, tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	events := make([]outbox.Event, 0)
	for rows.Next() {
		var ev outbox.Event
		var payload []byte
		if err := rows.Scan(&ev.EventID, &ev.TenantID, &ev.OccurredAt, &ev.SchemaVersion,
			&ev.AggregateType, &ev.AggregateID, &ev.EventType, &payload); err != nil {
			t.Fatal(err)
		}
		ev.Payload = payload
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	writer := sink.NewHTTPWriter(chURL, "boosters",
		envOr("CLICKHOUSE_USER", "boosters"), envOr("CLICKHOUSE_PASSWORD", "boosters_dev_only"))
	if err := sink.New(writer).HandleBatch(ctx, events); err != nil {
		t.Fatalf("sink projection: %v", err)
	}

	snaps, err := reconcile.New(&reconcile.PostgresSource{Pool: store.Pool}, writer).CheckOnce(ctx)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var found *reconcile.Snapshot
	for i := range snaps {
		if snaps[i].Tenant == tenant {
			found = &snaps[i]
		}
	}
	if found == nil {
		t.Fatalf("tenant %s missing from snapshots: %+v", tenant, snaps)
	}
	if found.DriftMinor != 0 || found.CountDrift != 0 ||
		found.PG.Rounds != 1 || found.CH.Rounds != 1 ||
		found.PG.StakeMinor != 1000 || found.CH.StakeMinor != 1000 ||
		found.PG.AdjustmentMinor != 60 || found.CH.AdjustmentMinor != 60 ||
		found.PG.Grants != 1 || found.CH.Grants != 1 {
		t.Fatalf("unexpected reconciliation: %+v", found)
	}
	saved, err := writer.QueryRows(ctx,
		"SELECT drift_minor, count_drift FROM boosters.reconciliation_snapshots WHERE tenant_id='"+tenant+"'")
	if err != nil || len(saved) != 1 {
		t.Fatalf("snapshot persistence: %+v, %v", saved, err)
	}
}

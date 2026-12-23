package sink_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/sink"
)

func testWriter(t *testing.T) *sink.HTTPWriter {
	t.Helper()
	url := os.Getenv("CLICKHOUSE_URL")
	if url == "" {
		t.Skip("CLICKHOUSE_URL not set")
	}
	return sink.NewHTTPWriter(url, "boosters",
		env("CLICKHOUSE_USER", "boosters"), env("CLICKHOUSE_PASSWORD", "boosters_dev_only"))
}

func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func TestClickHouseProjectionAndMaterializedViews(t *testing.T) {
	w := testWriter(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	tenant := fmt.Sprintf("cht_%d", time.Now().UnixNano())

	svc := sink.New(w)
	ev, err := outbox.New(tenant, "round.settled", "round", "r-ch",
		map[string]any{"transaction_id": "tx-ch", "round_id": "r-ch", "player_id": "p1",
			"game_id": "slots-A", "currency": "EUR", "wallet_class": "REAL",
			"stake_minor": 1000, "payout_minor": 400, "total_adjustment_minor": 60,
			"trace_hash": "hash-ch", "catalog_version": "v1"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleBatch(ctx, []outbox.Event{ev, ev}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	rows, err := w.QueryRows(ctx,
		"SELECT event_id, stake_minor FROM boosters.round_settlements FINAL WHERE tenant_id='"+tenant+"'")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("FINAL rows = %d, want 1 (%+v)", len(rows), rows)
	}
	rtp, err := w.QueryRows(ctx,
		"SELECT stake_minor, returned_minor FROM boosters.effective_rtp WHERE tenant_id='"+tenant+"'")
	if err != nil {
		t.Fatal(err)
	}
	if len(rtp) != 1 {
		t.Fatalf("effective_rtp rows = %+v", rtp)
	}

	grantEv, err := outbox.New(tenant, "booster.granted", "grant", "g-ch",
		map[string]any{"id": tenant + ":grant:g-ch", "tenant_id": tenant, "player_id": "p1",
			"campaign_id": "c-ch", "definition_id": "d-ch", "cap_minor": 500,
			"remaining_rounds": 5}, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.HandleBatch(ctx, []outbox.Event{grantEv}); err != nil {
		t.Fatal(err)
	}
	burn, err := w.QueryRows(ctx,
		"SELECT reserved_minor FROM boosters.campaign_burn WHERE tenant_id='"+tenant+"'")
	if err != nil {
		t.Fatal(err)
	}
	if len(burn) != 1 {
		t.Fatalf("campaign_burn rows = %+v", burn)
	}
}

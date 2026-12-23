package sink_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/sink"
)

type fakeWriter struct {
	inserts map[string][]map[string]any
	queries []string
	rows    []map[string]any
}

func newFakeWriter() *fakeWriter {
	return &fakeWriter{inserts: make(map[string][]map[string]any)}
}

func (f *fakeWriter) InsertRows(_ context.Context, table string, rows []map[string]any) error {
	f.inserts[table] = append(f.inserts[table], rows...)
	return nil
}

func (f *fakeWriter) QueryRows(_ context.Context, q string) ([]map[string]any, error) {
	f.queries = append(f.queries, q)
	return f.rows, nil
}

func mustEvent(t *testing.T, evType string, payload any) outbox.Event {
	t.Helper()
	ev, err := outbox.New("t1", evType, "round", "r1", payload,
		time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestHandleBatchProjectsAllEventTypesAndDedupes(t *testing.T) {
	w := newFakeWriter()
	svc := sink.New(w)
	roundEv := mustEvent(t, "round.settled", map[string]any{
		"transaction_id": "tx-1", "round_id": "r1", "player_id": "p1", "game_id": "slots-A",
		"currency": "EUR", "wallet_class": "REAL", "stake_minor": 1000, "payout_minor": 400,
		"total_adjustment_minor": 60, "trace_hash": "abc", "catalog_version": "v1",
	})
	appliedEv := mustEvent(t, "booster.applied", map[string]any{
		"grant_id": "g1", "round_id": "r1", "definition_id": "d1",
		"campaign_id": "c1", "wallet_class": "REAL", "adjustment_minor": 60,
	})
	grantedEv := mustEvent(t, "booster.granted", domain.BoosterGrant{
		ID: "t1:grant:k1", TenantID: "t1", PlayerID: "p1", CampaignID: "c1",
		DefinitionID: "d1", CapMinor: 500, RemainingRounds: 5,
	})
	traceEv := mustEvent(t, "decision.trace", eval.DecisionTrace{
		TenantID: "t1", RoundID: "r1", TraceHash: "abc",
		Applied: []eval.AppliedBooster{{GrantID: "g1", AdjustmentMinor: 60}},
		Skipped: []eval.SkippedGrant{{GrantID: "g2", Reason: eval.SkipRGLimit}},
	})
	unknownEv := mustEvent(t, "booster.definition_published", map[string]string{"id": "d1"})
	batch := []outbox.Event{roundEv, appliedEv, grantedEv, traceEv, unknownEv, roundEv}
	if err := svc.HandleBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if len(w.inserts["round_settlements"]) != 1 ||
		w.inserts["round_settlements"][0]["stake_minor"] != int64(1000) ||
		w.inserts["round_settlements"][0]["booster_adjustment_minor"] != int64(60) {
		t.Fatalf("round_settlements = %+v", w.inserts["round_settlements"])
	}
	if len(w.inserts["booster_applications"]) != 1 ||
		w.inserts["booster_applications"][0]["campaign_id"] != "c1" {
		t.Fatalf("booster_applications = %+v", w.inserts["booster_applications"])
	}
	if len(w.inserts["grants_issued"]) != 1 ||
		w.inserts["grants_issued"][0]["cap_minor"] != int64(500) {
		t.Fatalf("grants_issued = %+v", w.inserts["grants_issued"])
	}
	if len(w.inserts["decision_events"]) != 1 {
		t.Fatalf("decision_events = %+v", w.inserts["decision_events"])
	}
	reasons, _ := json.Marshal(w.inserts["decision_events"][0]["skipped_reasons"])
	if string(reasons) != `["RG_LIMIT"]` {
		t.Fatalf("skipped_reasons = %s", reasons)
	}
	if len(w.inserts) != 4 {
		t.Fatalf("unexpected tables: %+v", w.inserts)
	}
	// Replaying the same batch writes nothing.
	if err := svc.HandleBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if len(w.inserts["round_settlements"]) != 1 {
		t.Fatal("duplicate event was re-inserted")
	}
}

func TestHandleBatchRejectsMalformedPayload(t *testing.T) {
	w := newFakeWriter()
	svc := sink.New(w)
	ev := mustEvent(t, "round.settled", "not-an-object")
	if err := svc.HandleBatch(context.Background(), []outbox.Event{ev}); err == nil {
		t.Fatal("expected error on malformed payload")
	}
	if len(w.inserts) != 0 {
		t.Fatal("partial writes on malformed payload")
	}
}

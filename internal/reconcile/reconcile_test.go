package reconcile_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/reconcile"
)

type fakePG struct{ totals map[string]reconcile.Totals }

func (f fakePG) FetchTotals(context.Context) (map[string]reconcile.Totals, error) {
	return f.totals, nil
}

type fakeCH struct {
	inserts map[string][]map[string]any
	rows    []map[string]any
}

func (f *fakeCH) InsertRows(_ context.Context, table string, rows []map[string]any) error {
	if f.inserts == nil {
		f.inserts = make(map[string][]map[string]any)
	}
	f.inserts[table] = append(f.inserts[table], rows...)
	return nil
}

func (f *fakeCH) QueryRows(context.Context, string) ([]map[string]any, error) {
	return f.rows, nil
}

func TestCheckOnceZeroAndNonZeroDrift(t *testing.T) {
	ch := &fakeCH{rows: []map[string]any{
		{"tenant_id": "t1", "rounds": float64(2), "stake": float64(2000), "adj": float64(120), "grants": float64(1)},
	}}
	pg := fakePG{totals: map[string]reconcile.Totals{
		"t1": {Rounds: 2, StakeMinor: 2000, AdjustmentMinor: 120, Grants: 1},
	}}
	svc := reconcile.New(pg, ch)
	svc.Now = func() time.Time { return time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC) }
	snaps, err := svc.CheckOnce(context.Background())
	if err != nil || len(snaps) != 1 || snaps[0].DriftMinor != 0 || snaps[0].CountDrift != 0 {
		t.Fatalf("zero-drift snapshots = %+v, %v", snaps, err)
	}
	snaps, err = reconcile.New(fakePG{totals: map[string]reconcile.Totals{
		"t1": {Rounds: 3, StakeMinor: 2500, AdjustmentMinor: 120, Grants: 1},
	}}, ch).CheckOnce(context.Background())
	if err != nil || snaps[0].DriftMinor != 500 || snaps[0].CountDrift != 1 {
		t.Fatalf("drift snapshots = %+v, %v", snaps, err)
	}
	all := ch.inserts["reconciliation_snapshots"]
	row := all[len(all)-1]
	if row["drift_minor"] != int64(500) || row["count_drift"] != int64(1) {
		t.Fatalf("snapshot row = %+v", row)
	}
}

func TestMetricsExposition(t *testing.T) {
	m := reconcile.NewMetrics()
	m.Set("t1", 0, 0)
	m.Set("evil\"label", 99, 99) // unsafe label must be ignored
	m.Set("t2", -250, 1)
	r := httptest.NewRecorder()
	m.Handler().ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := r.Body.String()
	if !strings.Contains(body, `booster_reconciliation_drift_minor{tenant="t1"} 0`) ||
		!strings.Contains(body, `booster_reconciliation_drift_minor{tenant="t2"} -250`) ||
		!strings.Contains(body, `booster_reconciliation_count_drift{tenant="t2"} 1`) ||
		strings.Contains(body, "evil") {
		t.Fatalf("metrics = %s", body)
	}
}

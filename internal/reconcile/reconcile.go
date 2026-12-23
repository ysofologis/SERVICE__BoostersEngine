// Package reconcile compares PostgreSQL authoritative totals against
// ClickHouse projections and records drift for alerting.
package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ysofologis/web3_boosters/internal/sink"
)

// Totals holds the comparable aggregates for one tenant.
type Totals struct {
	Rounds          uint64
	StakeMinor      int64
	AdjustmentMinor int64
	Grants          uint64
}

// Snapshot is one tenant's PG-vs-ClickHouse comparison at a point in time.
type Snapshot struct {
	Tenant     string
	CheckedAt  time.Time
	PG         Totals
	CH         Totals
	DriftMinor int64
	CountDrift int64
}

// PGSource reads authoritative aggregates from PostgreSQL.
type PGSource interface {
	FetchTotals(ctx context.Context) (map[string]Totals, error)
}

// PostgresSource implements PGSource on a pgxpool.
type PostgresSource struct {
	Pool *pgxpool.Pool
}

// FetchTotals reads settled rounds, stake/booster postings and grants per tenant.
func (p *PostgresSource) FetchTotals(ctx context.Context) (map[string]Totals, error) {
	out := make(map[string]Totals)
	put := func(tenant string) Totals { return out[tenant] }

	rows, err := p.Pool.Query(ctx, `SELECT tenant_id, count(*) FROM decision_traces GROUP BY tenant_id`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var t string
		var n uint64
		if err := rows.Scan(&t, &n); err != nil {
			rows.Close()
			return nil, err
		}
		v := put(t)
		v.Rounds = n
		out[t] = v
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rows, err = p.Pool.Query(ctx, `SELECT tenant_id,
        coalesce(sum(CASE WHEN reason='ROUND_STAKE' AND amount_minor<0
                          AND account_id NOT LIKE '%:HOUSE:%' AND transaction_id <> 'genesis'
                          THEN -amount_minor ELSE 0 END), 0),
        coalesce(sum(CASE WHEN reason='BOOSTER_PAYOUT' AND amount_minor>0
                          AND account_id NOT LIKE '%:HOUSE:%' AND transaction_id <> 'genesis'
                          THEN amount_minor ELSE 0 END), 0)
        FROM postings GROUP BY tenant_id`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var t string
		var stake, adj int64
		if err := rows.Scan(&t, &stake, &adj); err != nil {
			rows.Close()
			return nil, err
		}
		v := put(t)
		v.StakeMinor, v.AdjustmentMinor = stake, adj
		out[t] = v
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rows, err = p.Pool.Query(ctx, `SELECT tenant_id, count(*) FROM booster_grants GROUP BY tenant_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var t string
		var n uint64
		if err := rows.Scan(&t, &n); err != nil {
			return nil, err
		}
		v := put(t)
		v.Grants = n
		out[t] = v
	}
	return out, rows.Err()
}

// Service runs periodic reconciliation and publishes drift metrics.
type Service struct {
	PG      PGSource
	CH      sink.Writer
	Metrics *Metrics
	Now     func() time.Time
}

// New creates a reconciliation Service with a fresh metrics registry.
func New(pg PGSource, ch sink.Writer) *Service {
	return &Service{PG: pg, CH: ch, Metrics: NewMetrics(), Now: time.Now}
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// CheckOnce compares both stores for every tenant, writes snapshots to
// ClickHouse and updates the drift gauges.
func (s *Service) CheckOnce(ctx context.Context) ([]Snapshot, error) {
	pgTotals, err := s.PG.FetchTotals(ctx)
	if err != nil {
		return nil, err
	}
	chTotals, err := s.fetchCHTotals(ctx)
	if err != nil {
		return nil, err
	}
	tenants := make(map[string]struct{}, len(pgTotals)+len(chTotals))
	for t := range pgTotals {
		tenants[t] = struct{}{}
	}
	for t := range chTotals {
		tenants[t] = struct{}{}
	}
	names := make([]string, 0, len(tenants))
	for t := range tenants {
		names = append(names, t)
	}
	sort.Strings(names)

	checkedAt := s.now()
	rows := make([]map[string]any, 0, len(names))
	snapshots := make([]Snapshot, 0, len(names))
	for _, t := range names {
		pg, ch := pgTotals[t], chTotals[t]
		moneyDrift := (pg.StakeMinor + pg.AdjustmentMinor) - (ch.StakeMinor + ch.AdjustmentMinor)
		countDrift := int64(pg.Rounds) - int64(ch.Rounds) + int64(pg.Grants) - int64(ch.Grants)
		snap := Snapshot{
			Tenant: t, CheckedAt: checkedAt, PG: pg, CH: ch,
			DriftMinor: moneyDrift, CountDrift: countDrift,
		}
		snapshots = append(snapshots, snap)
		rows = append(rows, map[string]any{
			"tenant_id": t, "checked_at": checkedAt.Format("2006-01-02 15:04:05.000"),
			"pg_rounds": pg.Rounds, "ch_rounds": ch.Rounds,
			"pg_stake_minor": pg.StakeMinor, "ch_stake_minor": ch.StakeMinor,
			"pg_adjustment_minor": pg.AdjustmentMinor, "ch_adjustment_minor": ch.AdjustmentMinor,
			"pg_grants": pg.Grants, "ch_grants": ch.Grants,
			"drift_minor": moneyDrift, "count_drift": countDrift,
		})
		if s.Metrics != nil {
			s.Metrics.Set(t, moneyDrift, countDrift)
		}
	}
	if err := s.CH.InsertRows(ctx, "reconciliation_snapshots", rows); err != nil {
		return nil, fmt.Errorf("persist snapshots: %w", err)
	}
	return snapshots, nil
}

// Run executes CheckOnce on a ticker until ctx is cancelled.
func (s *Service) Run(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := s.CheckOnce(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) fetchCHTotals(ctx context.Context) (map[string]Totals, error) {
	out := make(map[string]Totals)
	queries := []struct {
		q     string
		apply func(*Totals, map[string]any)
	}{
		{
			`SELECT tenant_id, uniqExact(round_id) AS rounds, sum(stake_minor) AS stake
             FROM boosters.round_settlements FINAL GROUP BY tenant_id`,
			func(t *Totals, r map[string]any) {
				t.Rounds = toUint(r["rounds"])
				t.StakeMinor = toInt(r["stake"])
			},
		},
		{
			`SELECT tenant_id, sum(adjustment_minor) AS adj
             FROM boosters.booster_applications FINAL GROUP BY tenant_id`,
			func(t *Totals, r map[string]any) { t.AdjustmentMinor = toInt(r["adj"]) },
		},
		{
			`SELECT tenant_id, count() AS grants FROM boosters.grants_issued FINAL GROUP BY tenant_id`,
			func(t *Totals, r map[string]any) { t.Grants = toUint(r["grants"]) },
		},
	}
	for _, item := range queries {
		rows, err := s.CH.QueryRows(ctx, item.q)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			tenant, _ := r["tenant_id"].(string)
			v := out[tenant]
			item.apply(&v, r)
			out[tenant] = v
		}
	}
	return out, nil
}

func toInt(v any) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	case int64:
		return n
	case uint64:
		return int64(n)
	case string:
		i, _ := strconv.ParseInt(n, 10, 64)
		return i
	default:
		return 0
	}
}

func toUint(v any) uint64 {
	n := toInt(v)
	if n < 0 {
		return 0
	}
	return uint64(n)
}

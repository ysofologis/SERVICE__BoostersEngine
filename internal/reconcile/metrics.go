package reconcile

import (
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"sync"
)

var safeLabel = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Metrics exposes reconciliation drift as Prometheus text-format gauges.
type Metrics struct {
	mu         sync.Mutex
	drift      map[string]int64
	countDrift map[string]int64
}

// NewMetrics creates an empty drift registry.
func NewMetrics() *Metrics {
	return &Metrics{drift: make(map[string]int64), countDrift: make(map[string]int64)}
}

// Set records the latest signed money drift and count drift for a tenant.
func (m *Metrics) Set(tenant string, driftMinor, countDrift int64) {
	if !safeLabel.MatchString(tenant) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.drift[tenant] = driftMinor
	m.countDrift[tenant] = countDrift
}

// Handler returns a Prometheus scrape endpoint for the drift gauges.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintln(w, "# HELP booster_reconciliation_drift_minor Signed minor-unit drift between PostgreSQL and ClickHouse.")
		fmt.Fprintln(w, "# TYPE booster_reconciliation_drift_minor gauge")
		tenants := make([]string, 0, len(m.drift))
		for t := range m.drift {
			tenants = append(tenants, t)
		}
		sort.Strings(tenants)
		for _, t := range tenants {
			fmt.Fprintf(w, "booster_reconciliation_drift_minor{tenant=%q} %d\n", t, m.drift[t])
		}
		fmt.Fprintln(w, "# HELP booster_reconciliation_count_drift Round/grant count drift between PostgreSQL and ClickHouse.")
		fmt.Fprintln(w, "# TYPE booster_reconciliation_count_drift gauge")
		for _, t := range tenants {
			fmt.Fprintf(w, "booster_reconciliation_count_drift{tenant=%q} %d\n", t, m.countDrift[t])
		}
	})
}

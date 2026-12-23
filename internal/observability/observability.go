// Package observability provides Prometheus text metrics and W3C traceparent
// span logging for the Boosters services.
package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"sync"
	"time"
)

var safeLabel = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

var histogramBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}

// Metrics holds settlement counters and latency histogram buckets by tenant.
type Metrics struct {
	mu       sync.Mutex
	counters map[string]map[string]uint64 // tenant -> outcome -> count
	adjust   map[string]int64             // tenant -> total booster adjustment
	buckets  map[string][]uint64          // tenant -> cumulative counts per bucket
	sum      map[string]float64           // tenant -> total duration seconds
	count    map[string]uint64
}

// NewMetrics creates an empty registry.
func NewMetrics() *Metrics {
	return &Metrics{
		counters: make(map[string]map[string]uint64),
		adjust:   make(map[string]int64),
		buckets:  make(map[string][]uint64),
		sum:      make(map[string]float64),
		count:    make(map[string]uint64),
	}
}

// ObserveSettlement records one settlement outcome, duration and booster adjustment.
func (m *Metrics) ObserveSettlement(tenant, outcome string, duration time.Duration, adjustmentMinor int64) {
	if !safeLabel.MatchString(tenant) || !safeLabel.MatchString(outcome) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counters[tenant] == nil {
		m.counters[tenant] = make(map[string]uint64)
	}
	m.counters[tenant][outcome]++
	m.adjust[tenant] += adjustmentMinor
	m.count[tenant]++
	m.sum[tenant] += duration.Seconds()
	b := m.buckets[tenant]
	if b == nil {
		b = make([]uint64, len(histogramBuckets))
		m.buckets[tenant] = b
	}
	sec := duration.Seconds()
	for i, upper := range histogramBuckets {
		if sec <= upper {
			b[i]++
		}
	}
}

// Handler exposes the settlement metrics in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintln(w, "# HELP booster_settle_total Settlements by tenant and outcome.")
		fmt.Fprintln(w, "# TYPE booster_settle_total counter")
		tenants := make([]string, 0, len(m.counters))
		for t := range m.counters {
			tenants = append(tenants, t)
		}
		sort.Strings(tenants)
		for _, t := range tenants {
			outcomes := make([]string, 0, len(m.counters[t]))
			for o := range m.counters[t] {
				outcomes = append(outcomes, o)
			}
			sort.Strings(outcomes)
			for _, o := range outcomes {
				fmt.Fprintf(w, "booster_settle_total{tenant=%q,outcome=%q} %d\n", t, o, m.counters[t][o])
			}
		}
		fmt.Fprintln(w, "# HELP booster_settle_adjustment_minor_total Total booster credit by tenant.")
		fmt.Fprintln(w, "# TYPE booster_settle_adjustment_minor_total counter")
		for _, t := range tenants {
			fmt.Fprintf(w, "booster_settle_adjustment_minor_total{tenant=%q} %d\n", t, m.adjust[t])
		}
		fmt.Fprintln(w, "# HELP booster_settle_duration_seconds Settlement latency histogram.")
		fmt.Fprintln(w, "# TYPE booster_settle_duration_seconds histogram")
		for _, t := range tenants {
			b := m.buckets[t]
			for i, upper := range histogramBuckets {
				fmt.Fprintf(w, "booster_settle_duration_seconds_bucket{tenant=%q,le=%q} %d\n",
					t, fmt.Sprint(upper), b[i])
			}
			fmt.Fprintf(w, "booster_settle_duration_seconds_bucket{tenant=%q,le=\"+Inf\"} %d\n", t, m.count[t])
			fmt.Fprintf(w, "booster_settle_duration_seconds_sum{tenant=%q} %.6f\n", t, m.sum[t])
			fmt.Fprintf(w, "booster_settle_duration_seconds_count{tenant=%q} %d\n", t, m.count[t])
		}
	})
}

// Tracer emits structured span logs correlated by W3C traceparent.
type Tracer struct {
	Logger *slog.Logger
}

// NewTracer creates a Tracer over the provided slog logger.
func NewTracer(logger *slog.Logger) *Tracer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Tracer{Logger: logger}
}

type traceKey struct{}

// WithTraceparent attaches an inbound W3C traceparent to the context.
func WithTraceparent(ctx context.Context, traceparent string) context.Context {
	return context.WithValue(ctx, traceKey{}, traceparent)
}

// TraceparentFromContext extracts an inbound W3C traceparent, if present.
func TraceparentFromContext(ctx context.Context) string {
	v, _ := ctx.Value(traceKey{}).(string)
	return v
}

// ExtractTraceID parses a W3C traceparent header (00-<32hex>-<16hex>-<2hex>).
func ExtractTraceID(traceparent string) string {
	if len(traceparent) < 55 || traceparent[:3] != "00-" {
		return ""
	}
	id := traceparent[3:35]
	if !isHex(id) {
		return ""
	}
	return id
}

// Start returns a child span logger carrying a fresh span ID and the caller's
// trace ID (or a new trace ID when none was supplied).
func (t *Tracer) Start(ctx context.Context, traceparent, action, tenantID string) (*slog.Logger, string) {
	traceID := ExtractTraceID(traceparent)
	if traceID == "" {
		traceID = randomHex(16)
	}
	spanID := randomHex(8)
	return t.Logger.With("trace_id", traceID, "span_id", spanID,
		"action", action, "tenant_id", tenantID), traceID
}

func isHex(s string) bool {
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%016x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

package security

import (
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type bucket struct {
	tokens float64
	last   time.Time
}

// Limiter is a per-tenant token bucket guarding API entry points.
type Limiter struct {
	mu      sync.Mutex
	buckets map[string]bucket
	rate    float64
	burst   float64
	now     func() time.Time
}

// NewLimiter creates a token bucket limiter with the given sustained rate and burst.
func NewLimiter(ratePerSec, burst int) *Limiter {
	if ratePerSec <= 0 || burst <= 0 {
		return nil
	}
	return &Limiter{
		buckets: make(map[string]bucket),
		rate:    float64(ratePerSec), burst: float64(burst), now: time.Now,
	}
}

// SetNow overrides the clock (test helper).
func (l *Limiter) SetNow(fn func() time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.now = fn
}

// Allow consumes one token for the tenant, refilling based on elapsed time.
func (l *Limiter) Allow(tenantID string) error {
	if l == nil {
		return nil
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[tenantID]
	if b.last.IsZero() {
		b.tokens, b.last = l.burst, now
	}
	b.tokens += now.Sub(b.last).Seconds() * l.rate
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	b.last = now
	if b.tokens < 1 {
		return status.Errorf(codes.ResourceExhausted, "tenant %s rate limit exceeded", tenantID)
	}
	b.tokens--
	l.buckets[tenantID] = b
	return nil
}

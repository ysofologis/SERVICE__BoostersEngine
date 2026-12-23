package security_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/security"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthenticatorJWTAndTenantClaim(t *testing.T) {
	key := []byte("test-hmac-key-32-bytes-long-000000")
	auth := security.NewAuthenticator(key)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	auth.Now = func() time.Time { return now }
	tok, err := auth.Sign("t1")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := auth.Authenticate("t1", "Bearer "+tok); err != nil || got != "t1" {
		t.Fatalf("valid token: %q, %v", got, err)
	}
	if _, err := auth.Authenticate("t2", "Bearer "+tok); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-tenant claim: %v", err)
	}
	if _, err := auth.Authenticate("t1", "Bearer "+tok+"x"); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("tampered token: %v", err)
	}
	if _, err := auth.Authenticate("", "Bearer "+tok); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing header: %v", err)
	}
	auth.Now = func() time.Time { return now.Add(2 * time.Hour) }
	if _, err := auth.Authenticate("t1", "Bearer "+tok); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expired token: %v", err)
	}
	if got, err := security.NewAuthenticator(nil).Authenticate("t1", ""); err != nil || got != "t1" {
		t.Fatalf("demo mode: %q, %v", got, err)
	}
}

func TestRateLimiterBurstAndRefill(t *testing.T) {
	l := security.NewLimiter(1, 2)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	l.SetNow(func() time.Time { return now })
	for i := 0; i < 2; i++ {
		if err := l.Allow("t1"); err != nil {
			t.Fatalf("burst request %d: %v", i, err)
		}
	}
	if err := l.Allow("t1"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %v", err)
	}
	if err := l.Allow("t2"); err != nil {
		t.Fatalf("other tenant should be unaffected: %v", err)
	}
	l.SetNow(func() time.Time { return now.Add(2 * time.Second) })
	if err := l.Allow("t1"); err != nil {
		t.Fatalf("refilled request: %v", err)
	}
}

func TestRedactorAndAuditLog(t *testing.T) {
	r := security.NewRedactor([]byte("pii-key"))
	ev, err := outbox.New("t1", "round.settled", "round", "r1",
		map[string]any{
			"player_id": "p1", "round_id": "r1", "stake_minor": 1000,
			"postings": []map[string]any{
				{"account_id": "t1:player:p1:REAL:EUR", "amount": -1000},
			},
		}, time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	redacted, err := r.RedactEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	raw := string(redacted.Payload)
	if strings.Contains(raw, "p1") || !strings.Contains(raw, "redacted_") ||
		!strings.Contains(raw, "\"round_id\":\"r1\"") || !strings.Contains(raw, "stake_minor") {
		t.Fatalf("redaction failed: %s", raw)
	}
	if r.Pseudonym("t1", "p1") != r.Pseudonym("t1", "p1") {
		t.Fatal("pseudonym not deterministic")
	}
	var buf bytes.Buffer
	audit := security.NewAuditLogger(slog.New(slog.NewJSONHandler(&buf, nil)), r)
	audit.Record(context.Background(), "settle_round", "t1", "api-client",
		"t1:player:p1:REAL:EUR", "ok", "hash123")
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "p1") || line["trace_hash"] != "hash123" || line["action"] != "settle_round" {
		t.Fatalf("audit line = %s", buf.String())
	}
}

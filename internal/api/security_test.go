package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	boostersv1 "github.com/ysofologis/web3_boosters/gen/boosters/v1"
	"github.com/ysofologis/web3_boosters/internal/api"
	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/security"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newServer(rate, burst int) (*api.Server, *security.Authenticator, *memory.Store) {
	s := memory.New()
	auth := security.NewAuthenticator([]byte("api-test-key-32-bytes-long-00001"))
	svc := &api.Server{
		Settlement: settlement.NewService(s),
		Catalog:    catalog.NewService(s),
		Campaign:   campaign.NewService(s),
		Grant:      grant.NewService(s),
		Auth:       auth,
		Limiter:    security.NewLimiter(rate, burst),
		Audit:      security.NewAuditLogger(slog.New(slog.NewJSONHandler(io.Discard, nil)), nil),
	}
	return svc, auth, s
}

func TestRESTAuthTenantClaimAndRateLimit(t *testing.T) {
	svc, auth, _ := newServer(1, 1)
	handler := svc.RESTMiddleware(svc.RESTHandler())
	tok, err := auth.Sign("t1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{
		"tenant_id":       "t1",
		"definition_json": `{"tenant_id":"t1","slug":"cb","type":"CASHBACK","params":{"cashback_bps":1000}}`,
	})
	req := func(tenantID, bearer string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/definitions", bytes.NewReader(body))
		r.Header.Set("X-Tenant-ID", tenantID)
		if bearer != "" {
			r.Header.Set("Authorization", "Bearer "+bearer)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	if w := req("t1", tok); w.Code != http.StatusCreated {
		t.Fatalf("valid request: %d %s", w.Code, w.Body.String())
	}
	if w := req("t1", tok); w.Code != http.StatusTooManyRequests {
		t.Fatalf("rate limit: %d %s", w.Code, w.Body.String())
	}
	// Fresh limiter for claim-mismatch checks.
	svc2, auth2, _ := newServer(100, 200)
	h2 := svc2.RESTMiddleware(svc2.RESTHandler())
	tok2, _ := auth2.Sign("t1")
	for _, tc := range []struct {
		name, tenantID, bearer string
		want                   int
	}{
		{"cross tenant claim", "t2", tok2, http.StatusForbidden},
		{"missing token", "t1", "", http.StatusUnauthorized},
	} {
		r := httptest.NewRequest(http.MethodPost, "/v1/definitions", bytes.NewReader(body))
		r.Header.Set("X-Tenant-ID", tc.tenantID)
		if tc.bearer != "" {
			r.Header.Set("Authorization", "Bearer "+tc.bearer)
		}
		w := httptest.NewRecorder()
		h2.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("%s: got %d want %d (%s)", tc.name, w.Code, tc.want, w.Body.String())
		}
	}
}

func TestCrossTenantRPCIsolation(t *testing.T) {
	svc, _, _ := newServer(100, 200)
	ctx := tenant.WithID(context.Background(), "t1")
	cases := []struct {
		name string
		call func() error
	}{
		{"settle_round", func() error {
			_, err := svc.SettleRound(ctx, &boostersv1.SettleRoundRequest{TenantId: "t2"})
			return err
		}},
		{"get_decision_trace", func() error {
			_, err := svc.GetDecisionTrace(ctx, &boostersv1.GetDecisionTraceRequest{TenantId: "t2"})
			return err
		}},
		{"publish_definition", func() error {
			_, err := svc.PublishDefinition(ctx, &boostersv1.PublishDefinitionRequest{TenantId: "t2"})
			return err
		}},
		{"create_campaign", func() error {
			_, err := svc.CreateCampaign(ctx, &boostersv1.CreateCampaignRequest{TenantId: "t2"})
			return err
		}},
		{"activate_grant", func() error {
			_, err := svc.ActivateGrant(ctx, &boostersv1.ActivateGrantRequest{TenantId: "t2"})
			return err
		}},
		{"revoke_grant", func() error {
			_, err := svc.RevokeGrant(ctx, &boostersv1.RevokeGrantRequest{TenantId: "t2"})
			return err
		}},
	}
	for _, tc := range cases {
		if err := tc.call(); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("%s: expected PermissionDenied, got %v", tc.name, err)
		}
	}
}

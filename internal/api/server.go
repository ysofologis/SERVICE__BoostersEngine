// Server implements all four generated gRPC service interfaces and the REST
// JSON adapter, enforcing tenant isolation, rate limits and audit logging.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	boostersv1 "github.com/ysofologis/web3_boosters/gen/boosters/v1"
	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/observability"
	"github.com/ysofologis/web3_boosters/internal/security"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
	"github.com/ysofologis/web3_boosters/internal/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// AuthInterceptor authenticates the tenant claim, enforces the per-tenant rate
// limit and stores the verified tenant ID in the request context.
func (s *Server) AuthInterceptor() func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		headerTenant := first(md.Get("x-tenant-id"))
		id, err := s.Auth.Authenticate(headerTenant, first(md.Get("authorization")))
		if err != nil {
			return nil, err
		}
		if err := s.Limiter.Allow(id); err != nil {
			return nil, err
		}
		ctx = tenant.WithID(ctx, id)
		if tp := first(md.Get("traceparent")); tp != "" {
			ctx = observability.WithTraceparent(ctx, tp)
		}
		return handler(ctx, req)
	}
}

// RESTMiddleware applies the same authentication, rate limiting and tenant
// context propagation to HTTP/JSON requests.
func (s *Server) RESTMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := s.Auth.Authenticate(r.Header.Get("X-Tenant-ID"), r.Header.Get("Authorization"))
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		if err := s.Limiter.Allow(id); err != nil {
			writeHTTPError(w, err)
			return
		}
		ctx := tenant.WithID(r.Context(), id)
		if tp := r.Header.Get("Traceparent"); tp != "" {
			ctx = observability.WithTraceparent(ctx, tp)
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// Server implements all four generated gRPC service interfaces.
type Server struct {
	boostersv1.UnimplementedSettlementServiceServer
	boostersv1.UnimplementedCatalogServiceServer
	boostersv1.UnimplementedCampaignServiceServer
	boostersv1.UnimplementedGrantServiceServer

	Settlement *settlement.Service
	Catalog    *catalog.Service
	Campaign   *campaign.Service
	Grant      *grant.Service
	Auth       *security.Authenticator
	Limiter    *security.Limiter
	Audit      *security.AuditLogger
	Metrics    *observability.Metrics
	Tracer     *observability.Tracer
}

// SettleRound ingests a round and returns the decision trace or a replay.
func (s *Server) SettleRound(ctx context.Context, req *boostersv1.SettleRoundRequest) (*boostersv1.SettleRoundResponse, error) {
	if err := tenant.Require(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	started := time.Now()
	span, _ := s.Tracer.Start(ctx, observability.TraceparentFromContext(ctx),
		"settle_round", req.GetTenantId())
	occurredAt, err := parseTime(req.GetOccurredAt())
	if err != nil {
		s.recordSettle(req.GetTenantId(), "invalid_argument", time.Since(started), 0, span)
		return nil, status.Errorf(codes.InvalidArgument, "occurred_at: %v", err)
	}
	res, err := s.Settlement.SettleRound(ctx, settlement.Input{
		Round: eval.Round{
			TenantID: req.GetTenantId(), GameID: req.GetGameId(), RoundID: req.GetRoundId(),
			PlayerID: req.GetPlayerId(), VIPTier: int(req.GetVipTier()),
			StakeMinor: req.GetStakeMinor(), PayoutMinor: req.GetPayoutMinor(),
			Wallet: ledger.WalletClass(req.GetWalletClass()), OccurredAt: occurredAt,
		},
		Currency:       req.GetCurrency(),
		TransactionID:  req.GetTransactionId(),
		IdempotencyKey: req.GetIdempotencyKey(),
		RG: eval.RGContext{
			SelfExcluded:          req.GetSelfExcluded(),
			RemainingDepositLimit: req.GetRemainingDepositLimit(),
			RemainingLossLimit:    req.GetRemainingLossLimit(),
		},
	})
	if err != nil {
		s.recordSettle(req.GetTenantId(), "error", time.Since(started), 0, span)
		return nil, toStatus(err)
	}
	outcome := "committed"
	if res.Replayed {
		outcome = "replayed"
	}
	s.recordSettle(req.GetTenantId(), outcome, time.Since(started), res.Trace.TotalAdjustmentMinor, span)
	out := &boostersv1.SettleRoundResponse{
		TransactionId:        res.TransactionID,
		TraceHash:            res.Trace.TraceHash,
		TotalAdjustmentMinor: res.Trace.TotalAdjustmentMinor,
		Replayed:             res.Replayed,
	}
	for _, ap := range res.Trace.Applied {
		out.Applied = append(out.Applied, &boostersv1.AppliedBooster{
			GrantId: ap.GrantID, DefinitionId: ap.DefinitionID,
			AdjustmentMinor: ap.AdjustmentMinor, WalletClass: string(ap.Wallet),
		})
	}
	for _, sk := range res.Trace.Skipped {
		out.Skipped = append(out.Skipped, &boostersv1.SkippedGrant{
			GrantId: sk.GrantID, Reason: string(sk.Reason),
		})
	}
	b, err := json.Marshal(res.Trace)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	out.DecisionJson = string(b)
	s.Audit.Record(ctx, "settle_round", req.GetTenantId(), "api-client",
		req.GetRoundId(), "ok", res.Trace.TraceHash)
	return out, nil
}

// GetDecisionTrace returns the stored trace hash and decision JSON for a round.
func (s *Server) GetDecisionTrace(ctx context.Context, req *boostersv1.GetDecisionTraceRequest) (*boostersv1.GetDecisionTraceResponse, error) {
	if err := tenant.Require(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	hash, decision, err := s.Settlement.GetDecisionTrace(ctx, req.GetTenantId(), req.GetRoundId())
	if err != nil {
		if errors.Is(err, storage.ErrTraceNotFound) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, toStatus(err)
	}
	return &boostersv1.GetDecisionTraceResponse{TraceHash: hash, DecisionJson: string(decision)}, nil
}

// PublishDefinition publishes a versioned booster definition from JSON.
func (s *Server) PublishDefinition(ctx context.Context, req *boostersv1.PublishDefinitionRequest) (*boostersv1.PublishDefinitionResponse, error) {
	if err := tenant.Require(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	var def domain.BoosterDefinition
	if err := json.Unmarshal([]byte(req.GetDefinitionJson()), &def); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "definition_json: %v", err)
	}
	if def.TenantID != req.GetTenantId() {
		return nil, status.Error(codes.InvalidArgument, "tenant mismatch")
	}
	published, err := s.Catalog.Publish(ctx, def)
	if err != nil {
		return nil, toStatus(err)
	}
	s.Audit.Record(ctx, "publish_definition", req.GetTenantId(), "tenant-admin", published.ID, "ok", "")
	return &boostersv1.PublishDefinitionResponse{DefinitionId: published.ID, Version: int32(published.Version)}, nil
}

// CreateCampaign creates and optionally activates a campaign from JSON.
func (s *Server) CreateCampaign(ctx context.Context, req *boostersv1.CreateCampaignRequest) (*boostersv1.CreateCampaignResponse, error) {
	if err := tenant.Require(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	var c domain.Campaign
	if err := json.Unmarshal([]byte(req.GetCampaignJson()), &c); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "campaign_json: %v", err)
	}
	if c.TenantID != req.GetTenantId() {
		return nil, status.Error(codes.InvalidArgument, "tenant mismatch")
	}
	created, err := s.Campaign.Create(ctx, c, req.GetActivate())
	if err != nil {
		return nil, toStatus(err)
	}
	s.Audit.Record(ctx, "create_campaign", req.GetTenantId(), "tenant-admin", created.ID, "ok", "")
	return &boostersv1.CreateCampaignResponse{CampaignId: created.ID, Status: string(created.Status)}, nil
}

// ActivateGrant activates an idempotent player grant.
func (s *Server) ActivateGrant(ctx context.Context, req *boostersv1.ActivateGrantRequest) (*boostersv1.ActivateGrantResponse, error) {
	if err := tenant.Require(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	expiresAt, err := parseTime(req.GetExpiresAt())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "expires_at: %v", err)
	}
	g, err := s.Grant.Activate(ctx, grant.ActivateRequest{
		TenantID: req.GetTenantId(),
		Player: domain.Player{TenantID: req.GetTenantId(),
			ExternalPlayerID: req.GetPlayerId(), VIPTier: int(req.GetVipTier()), Country: req.GetCountry()},
		CampaignID: req.GetCampaignId(), DefinitionID: req.GetDefinitionId(),
		ActivationKey: req.GetActivationKey(), Rounds: req.GetRounds(),
		CapMinor: req.GetCapMinor(), ExpiresAt: expiresAt,
	})
	if err != nil {
		return nil, toStatus(err)
	}
	s.Audit.Record(ctx, "activate_grant", req.GetTenantId(), "tenant-admin", g.ID, "ok", "")
	return &boostersv1.ActivateGrantResponse{GrantId: g.ID, State: string(g.State)}, nil
}

// RevokeGrant revokes an active grant with a reason.
func (s *Server) RevokeGrant(ctx context.Context, req *boostersv1.RevokeGrantRequest) (*boostersv1.RevokeGrantResponse, error) {
	if err := tenant.Require(ctx, req.GetTenantId()); err != nil {
		return nil, err
	}
	if err := s.Grant.Revoke(ctx, req.GetTenantId(), req.GetGrantId(), req.GetReason()); err != nil {
		return nil, toStatus(err)
	}
	s.Audit.Record(ctx, "revoke_grant", req.GetTenantId(), "tenant-admin", req.GetGrantId(), "ok", "")
	return &boostersv1.RevokeGrantResponse{State: string(domain.GrantRevoked)}, nil
}

// RESTHandler returns an HTTP mux mapping JSON endpoints onto the same service implementations.
func (s *Server) RESTHandler() http.Handler {
	mux := http.NewServeMux()
	write := func(w http.ResponseWriter, code int, body any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}
	decode := func(w http.ResponseWriter, r *http.Request, dst any) bool {
		if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
			write(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return false
		}
		return true
	}
	mux.HandleFunc("POST /v1/settle-round", func(w http.ResponseWriter, r *http.Request) {
		var req boostersv1.SettleRoundRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := s.SettleRound(r.Context(), &req)
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		write(w, http.StatusOK, resp)
	})
	mux.HandleFunc("POST /v1/definitions", func(w http.ResponseWriter, r *http.Request) {
		var req boostersv1.PublishDefinitionRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := s.PublishDefinition(r.Context(), &req)
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		write(w, http.StatusCreated, resp)
	})
	mux.HandleFunc("POST /v1/campaigns", func(w http.ResponseWriter, r *http.Request) {
		var req boostersv1.CreateCampaignRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := s.CreateCampaign(r.Context(), &req)
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		write(w, http.StatusCreated, resp)
	})
	mux.HandleFunc("POST /v1/grants", func(w http.ResponseWriter, r *http.Request) {
		var req boostersv1.ActivateGrantRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := s.ActivateGrant(r.Context(), &req)
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		write(w, http.StatusCreated, resp)
	})
	mux.HandleFunc("POST /v1/grants/revoke", func(w http.ResponseWriter, r *http.Request) {
		var req boostersv1.RevokeGrantRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := s.RevokeGrant(r.Context(), &req)
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		write(w, http.StatusOK, resp)
	})
	mux.HandleFunc("GET /v1/traces", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.GetDecisionTrace(r.Context(), &boostersv1.GetDecisionTraceRequest{
			TenantId: r.URL.Query().Get("tenant_id"), RoundId: r.URL.Query().Get("round_id"),
		})
		if err != nil {
			writeHTTPError(w, err)
			return
		}
		write(w, http.StatusOK, resp)
	})
	return mux
}

func writeHTTPError(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	code := http.StatusInternalServerError
	switch st.Code() {
	case codes.InvalidArgument:
		code = http.StatusBadRequest
	case codes.Unauthenticated:
		code = http.StatusUnauthorized
	case codes.PermissionDenied:
		code = http.StatusForbidden
	case codes.NotFound:
		code = http.StatusNotFound
	case codes.Aborted, codes.FailedPrecondition, codes.AlreadyExists:
		code = http.StatusConflict
	case codes.ResourceExhausted:
		code = http.StatusTooManyRequests
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": st.Message(), "code": st.Code().String()})
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, fmt.Errorf("required")
	}
	return time.Parse(time.RFC3339Nano, s)
}

func toStatus(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, ledger.ErrIdempotencyConflict), errors.Is(err, domain.ErrActivationConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, ledger.ErrInsufficientFunds), errors.Is(err, domain.ErrBudgetExhausted),
		errors.Is(err, domain.ErrGrantExhausted), errors.Is(err, domain.ErrGrantExpired),
		errors.Is(err, domain.ErrNotEligible):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ledger.ErrBonusCashOut):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, ledger.ErrAccountNotFound), errors.Is(err, storage.ErrTraceNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrInvalidDefinition), errors.Is(err, domain.ErrInvalidCampaign),
		errors.Is(err, domain.ErrInvalidGrant), errors.Is(err, ledger.ErrInvalidTransaction),
		errors.Is(err, ledger.ErrUnbalanced), errors.Is(err, settlement.ErrInvalidSettlement):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// recordSettle updates metrics and emits a structured span log for one request.
func (s *Server) recordSettle(tenant, outcome string, d time.Duration, adj int64, span *slog.Logger) {
	if s.Metrics != nil {
		s.Metrics.ObserveSettlement(tenant, outcome, d, adj)
	}
	if span != nil {
		span.Info("span_end", "outcome", outcome, "duration_ms", float64(d.Microseconds())/1000,
			"adjustment_minor", adj)
	}
}

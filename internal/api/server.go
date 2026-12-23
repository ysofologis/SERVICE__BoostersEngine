// Package api exposes the Step 4 gRPC services and a thin REST JSON adapter
// sharing the same service implementations.
package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	boostersv1 "github.com/ysofologis/web3_boosters/gen/boosters/v1"
	"github.com/ysofologis/web3_boosters/internal/campaign"
	"github.com/ysofologis/web3_boosters/internal/catalog"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/grant"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/settlement"
	"github.com/ysofologis/web3_boosters/internal/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Authenticator verifies that the x-tenant-id header matches the tenant claim
// in the bearer token (HMAC-SHA256 of tenant_id). When Key is empty the local
// demo runs without tokens; never use empty Key outside local development.
// Authenticator verifies tenant bearer tokens via HMAC-SHA256 of the tenant ID.
type Authenticator struct {
	Key []byte
}

// Sign returns the tenant.signature token used by local clients and tests.
func (a Authenticator) Sign(tenantID string) string {
	if len(a.Key) == 0 {
		return ""
	}
	mac := hmac.New(sha256.New, a.Key)
	mac.Write([]byte(tenantID))
	return tenantID + "." + hex.EncodeToString(mac.Sum(nil))
}

// Verify checks that the bearer token matches the claimed tenant; empty key is local demo only.
func (a Authenticator) Verify(tenantID, bearer string) error {
	if len(a.Key) == 0 {
		return nil
	}
	bearer = strings.TrimPrefix(bearer, "Bearer ")
	expected := a.Sign(tenantID)
	if expected == "" || !hmac.Equal([]byte(bearer), []byte(expected)) {
		return status.Error(codes.PermissionDenied, "tenant claim mismatch")
	}
	return nil
}

func tenantFromContext(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "missing metadata")
	}
	v := md.Get("x-tenant-id")
	if len(v) == 0 || v[0] == "" {
		return "", status.Error(codes.Unauthenticated, "missing x-tenant-id")
	}
	return v[0], nil
}

// UnaryInterceptor enforces x-tenant-id and bearer verification on every gRPC call.
func (a Authenticator) UnaryInterceptor() func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		tenant, err := tenantFromContext(ctx)
		if err != nil {
			return nil, err
		}
		md, _ := metadata.FromIncomingContext(ctx)
		bearer := ""
		if a := md.Get("authorization"); len(a) > 0 {
			bearer = a[0]
		}
		if err := a.Verify(tenant, bearer); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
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
	Auth       Authenticator
}

// SettleRound ingests a round and returns the decision trace or a replay.
func (s *Server) SettleRound(ctx context.Context, req *boostersv1.SettleRoundRequest) (*boostersv1.SettleRoundResponse, error) {
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id required")
	}
	if err := s.Auth.Verify(req.GetTenantId(), ""); err != nil {
		return nil, err
	}
	occurredAt, err := parseTime(req.GetOccurredAt())
	if err != nil {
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
		return nil, toStatus(err)
	}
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
	return out, nil
}

// GetDecisionTrace returns the stored trace hash and decision JSON for a round.
func (s *Server) GetDecisionTrace(ctx context.Context, req *boostersv1.GetDecisionTraceRequest) (*boostersv1.GetDecisionTraceResponse, error) {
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
	return &boostersv1.PublishDefinitionResponse{DefinitionId: published.ID, Version: int32(published.Version)}, nil
}

// CreateCampaign creates and optionally activates a campaign from JSON.
func (s *Server) CreateCampaign(ctx context.Context, req *boostersv1.CreateCampaignRequest) (*boostersv1.CreateCampaignResponse, error) {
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
	return &boostersv1.CreateCampaignResponse{CampaignId: created.ID, Status: string(created.Status)}, nil
}

// ActivateGrant activates an idempotent player grant.
func (s *Server) ActivateGrant(ctx context.Context, req *boostersv1.ActivateGrantRequest) (*boostersv1.ActivateGrantResponse, error) {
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
	return &boostersv1.ActivateGrantResponse{GrantId: g.ID, State: string(g.State)}, nil
}

// RevokeGrant revokes an active grant with a reason.
func (s *Server) RevokeGrant(ctx context.Context, req *boostersv1.RevokeGrantRequest) (*boostersv1.RevokeGrantResponse, error) {
	if err := s.Grant.Revoke(ctx, req.GetTenantId(), req.GetGrantId(), req.GetReason()); err != nil {
		return nil, toStatus(err)
	}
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
	case codes.InvalidArgument, codes.Unauthenticated:
		code = http.StatusBadRequest
	case codes.PermissionDenied:
		code = http.StatusForbidden
	case codes.NotFound:
		code = http.StatusNotFound
	case codes.Aborted, codes.FailedPrecondition, codes.AlreadyExists:
		code = http.StatusConflict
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

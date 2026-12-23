// Package grant manages the player booster grant lifecycle (invariants I4, I7).
package grant

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

// Service activates, revokes and expires player booster grants.
type Service struct {
	Store storage.Store
	Now   func() time.Time
}

// NewService creates a grant Service over a unified Store.
func NewService(store storage.Store) *Service {
	return &Service{Store: store, Now: time.Now}
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// ActivateRequest carries the player, campaign, bound definition and cap for a grant activation.
type ActivateRequest struct {
	TenantID      string
	Player        domain.Player
	CampaignID    string
	DefinitionID  string
	ActivationKey string
	Rounds        int64
	CapMinor      int64
	ExpiresAt     time.Time
}

func (r ActivateRequest) validate(now time.Time) error {
	if r.TenantID == "" || r.Player.ExternalPlayerID == "" || r.Player.TenantID != r.TenantID ||
		r.CampaignID == "" || r.DefinitionID == "" || r.ActivationKey == "" {
		return domain.ErrInvalidGrant
	}
	if r.Rounds <= 0 || r.CapMinor <= 0 || !r.ExpiresAt.After(now) {
		return domain.ErrInvalidGrant
	}
	return nil
}

// Activate is idempotent on (tenant_id, activation_key) and reserves the
// grant's full liability cap against the campaign budget in the same transaction.
// Activate is idempotent on activation key and reserves the grant cap against campaign budget.
func (s *Service) Activate(ctx context.Context, req ActivateRequest) (domain.BoosterGrant, error) {
	now := s.now()
	if err := req.validate(now); err != nil {
		return domain.BoosterGrant{}, err
	}
	var out domain.BoosterGrant
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		existing, err := tx.GetGrantByActivationKey(ctx, req.TenantID, req.ActivationKey)
		if err != nil {
			return err
		}
		if existing != nil {
			if existing.PlayerID != req.Player.ExternalPlayerID ||
				existing.CampaignID != req.CampaignID || existing.DefinitionID != req.DefinitionID ||
				existing.CapMinor != req.CapMinor || existing.RemainingRounds != req.Rounds {
				return domain.ErrActivationConflict
			}
			out = *existing
			return nil
		}

		// Resolve the bound definition version before consuming budget; grants
		// stay bound to their version even after the catalog is edited.
		def, err := tx.GetDefinition(ctx, req.TenantID, definitionSlug(req.DefinitionID), definitionVersion(req.DefinitionID))
		if err != nil {
			return err
		}
		if def.ID != req.DefinitionID || def.Status != domain.DefinitionPublished {
			return domain.ErrInvalidGrant
		}

		c, err := tx.GetCampaignForUpdate(ctx, req.TenantID, req.CampaignID)
		if err != nil {
			return err
		}
		if err := req.Player.Matches(c.Targeting); err != nil {
			return err
		}
		allowed := false
		for _, id := range c.DefinitionIDs {
			if id == def.ID {
				allowed = true
				break
			}
		}
		if !allowed {
			return domain.ErrNotEligible
		}

		alreadyExhausted := c.Status == domain.CampaignBudgetExhausted
		err = c.Reserve(req.CapMinor, now)
		if err != nil {
			if !alreadyExhausted && c.Status == domain.CampaignBudgetExhausted {
				c.Version++
				if uerr := tx.UpdateCampaign(ctx, *c); uerr != nil {
					return uerr
				}
				ev, eerr := outbox.New(req.TenantID, "campaign.budget_exhausted", "campaign", c.ID, c, now)
				if eerr != nil {
					return eerr
				}
				_ = tx.InsertOutboxEvent(ctx, ev)
			}
			return err
		}
		if err := tx.UpdateCampaign(ctx, *c); err != nil {
			return err
		}

		g := domain.BoosterGrant{
			ID:                fmt.Sprintf("%s:grant:%s", req.TenantID, req.ActivationKey),
			TenantID:          req.TenantID,
			PlayerID:          req.Player.ExternalPlayerID,
			DefinitionID:      def.ID,
			DefinitionVersion: def.Version,
			CampaignID:        c.ID,
			ActivationKey:     req.ActivationKey,
			State:             domain.GrantActive,
			RemainingRounds:   req.Rounds,
			CapMinor:          req.CapMinor,
			ExpiresAt:         req.ExpiresAt,
			Version:           1,
			CreatedAt:         now,
			ActivatedAt:       now,
		}
		if err := g.Validate(); err != nil {
			return err
		}
		if err := tx.InsertGrant(ctx, g); err != nil {
			return err
		}
		ev, err := outbox.New(req.TenantID, "booster.granted", "grant", g.ID, g, now)
		if err != nil {
			return err
		}
		if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		if c.Status == domain.CampaignBudgetExhausted {
			ev, err := outbox.New(req.TenantID, "campaign.budget_exhausted", "campaign", c.ID, c, now)
			if err != nil {
				return err
			}
			if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
				return err
			}
		}
		out = g
		return nil
	})
	return out, err
}

// Revoke transitions an active grant to REVOKED with a reason and emits an outbox event.
func (s *Service) Revoke(ctx context.Context, tenantID, grantID, reason string) error {
	now := s.now()
	return s.Store.WithTx(ctx, func(tx storage.Tx) error {
		g, err := tx.GetGrantForUpdate(ctx, tenantID, grantID)
		if err != nil {
			return err
		}
		if err := g.Transition(domain.GrantRevoked, reason); err != nil {
			return err
		}
		if err := tx.UpdateGrant(ctx, *g); err != nil {
			return err
		}
		ev, err := outbox.New(tenantID, "booster.revoked", "grant", grantID, g, now)
		if err != nil {
			return err
		}
		return tx.InsertOutboxEvent(ctx, ev)
	})
}

// Expire transitions an expired active grant to EXPIRED and emits an outbox event.
func (s *Service) Expire(ctx context.Context, tenantID, grantID string) error {
	now := s.now()
	return s.Store.WithTx(ctx, func(tx storage.Tx) error {
		g, err := tx.GetGrantForUpdate(ctx, tenantID, grantID)
		if err != nil {
			return err
		}
		if g.State != domain.GrantActive || now.Before(g.ExpiresAt) {
			return domain.ErrIllegalTransition
		}
		if err := g.Transition(domain.GrantExpired, ""); err != nil {
			return err
		}
		if err := tx.UpdateGrant(ctx, *g); err != nil {
			return err
		}
		ev, err := outbox.New(tenantID, "booster.expired", "grant", grantID, g, now)
		if err != nil {
			return err
		}
		return tx.InsertOutboxEvent(ctx, ev)
	})
}

// List returns tenant-scoped grants, optionally filtered by player.
func (s *Service) List(ctx context.Context, tenantID, playerID string) ([]domain.BoosterGrant, error) {
	var out []domain.BoosterGrant
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		out, err = tx.ListGrants(ctx, tenantID, playerID)
		return err
	})
	return out, err
}

// Definition IDs follow "<tenant>:def:<slug>:v<version>".
func parseDefinitionID(id string) (tenant, slug string, version int, ok bool) {
	parts := strings.Split(id, ":")
	if len(parts) != 4 || parts[1] != "def" || parts[0] == "" || parts[2] == "" ||
		!strings.HasPrefix(parts[3], "v") {
		return "", "", 0, false
	}
	v, err := strconv.Atoi(strings.TrimPrefix(parts[3], "v"))
	if err != nil || v < 1 {
		return "", "", 0, false
	}
	return parts[0], parts[2], v, true
}

func definitionSlug(id string) string {
	_, slug, _, ok := parseDefinitionID(id)
	if !ok {
		return ""
	}
	return slug
}

func definitionVersion(id string) int {
	_, _, v, ok := parseDefinitionID(id)
	if !ok {
		return 0
	}
	return v
}

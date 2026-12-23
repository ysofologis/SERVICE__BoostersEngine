// Package campaign manages time-bounded, budget-capped promotional campaigns.
package campaign

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

// Service manages campaign creation, activation and atomic budget reservation.
type Service struct {
	Store storage.Store
	Now   func() time.Time
}

// NewService creates a campaign Service over a unified Store.
func NewService(store storage.Store) *Service {
	return &Service{Store: store, Now: time.Now}
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// Create inserts a campaign in DRAFT (or ACTIVE when activate=true).
func (s *Service) Create(ctx context.Context, input domain.Campaign, activate bool) (domain.Campaign, error) {
	if err := input.Validate(); err != nil {
		return domain.Campaign{}, err
	}
	if input.ID == "" {
		input.ID = fmt.Sprintf("%s:%d", slug(input.Name), input.StartsAt.Unix())
	}
	input.ID = fmt.Sprintf("%s:campaign:%s", input.TenantID, input.ID)
	input.Status = domain.CampaignDraft
	input.Version = 1
	input.CreatedAt = s.now()
	if activate {
		input.Status = domain.CampaignActive
	}
	var created domain.Campaign
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.InsertCampaign(ctx, input); err != nil {
			return err
		}
		ev, err := outbox.New(input.TenantID, "campaign.created", "campaign", input.ID, input, s.now())
		if err != nil {
			return err
		}
		if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		created = input
		return nil
	})
	return created, err
}

// Activate moves an in-window DRAFT campaign to ACTIVE under a row lock.
func (s *Service) Activate(ctx context.Context, tenantID, id string) (domain.Campaign, error) {
	var updated domain.Campaign
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		c, err := tx.GetCampaignForUpdate(ctx, tenantID, id)
		if err != nil {
			return err
		}
		if c.Status != domain.CampaignDraft {
			return domain.ErrInvalidCampaign
		}
		now := s.now()
		if now.Before(c.StartsAt) || !now.Before(c.EndsAt) {
			return domain.ErrInvalidCampaign
		}
		c.Status = domain.CampaignActive
		c.Version++
		if err := tx.UpdateCampaign(ctx, *c); err != nil {
			return err
		}
		ev, err := outbox.New(tenantID, "campaign.activated", "campaign", id, c, now)
		if err != nil {
			return err
		}
		if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		updated = *c
		return nil
	})
	return updated, err
}

// Reserve consumes campaign budget under FOR UPDATE (invariant I7). It is
// called at grant activation for the grant's full liability cap.
// Reserve consumes campaign budget under FOR UPDATE and emits exhaustion once (I7).
func (s *Service) Reserve(ctx context.Context, tenantID, id string, amount int64) error {
	now := s.now()
	return s.Store.WithTx(ctx, func(tx storage.Tx) error {
		c, err := tx.GetCampaignForUpdate(ctx, tenantID, id)
		if err != nil {
			return err
		}
		alreadyExhausted := c.Status == domain.CampaignBudgetExhausted
		err = c.Reserve(amount, now)
		if err != nil {
			if !alreadyExhausted && c.Status == domain.CampaignBudgetExhausted {
				c.Version++
				if uerr := tx.UpdateCampaign(ctx, *c); uerr != nil {
					return uerr
				}
				ev, eerr := outbox.New(tenantID, "campaign.budget_exhausted", "campaign", id, c, now)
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
		if c.Status == domain.CampaignBudgetExhausted {
			ev, err := outbox.New(tenantID, "campaign.budget_exhausted", "campaign", id, c, now)
			if err != nil {
				return err
			}
			if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
				return err
			}
		}
		return nil
	})
}

// Get locks and returns a campaign for a tenant.
func (s *Service) Get(ctx context.Context, tenantID, id string) (*domain.Campaign, error) {
	var out *domain.Campaign
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		out, err = tx.GetCampaignForUpdate(ctx, tenantID, id)
		return err
	})
	return out, err
}

// List returns all campaigns for a tenant.
func (s *Service) List(ctx context.Context, tenantID string) ([]domain.Campaign, error) {
	var out []domain.Campaign
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		out, err = tx.ListCampaigns(ctx, tenantID)
		return err
	})
	return out, err
}

func slug(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else if b.Len() > 0 {
			b.WriteByte('-')
		}
	}
	return strings.TrimRight(b.String(), "-")
}

// Package catalog manages versioned, immutable booster definitions.
package catalog

import (
	"context"
	"errors"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

var ErrVersionMismatch = errors.New("definition version must be latest+1")

// Service publishes and retires immutable, versioned booster definitions.
type Service struct {
	Store storage.Store
	Now   func() time.Time
}

// NewService creates a catalog Service over a unified Store.
func NewService(store storage.Store) *Service {
	return &Service{Store: store, Now: time.Now}
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// Publish creates a new immutable version of a definition. Omit Version to
// auto-assign latest+1; an explicit Version must equal latest+1.
// Publish appends a new immutable definition version and emits an outbox event.
func (s *Service) Publish(ctx context.Context, input domain.BoosterDefinition) (domain.BoosterDefinition, error) {
	var published domain.BoosterDefinition
	now := s.now()
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		latest, err := tx.LatestDefinitionVersion(ctx, input.TenantID, input.Slug)
		if err != nil {
			return err
		}
		if input.Version == 0 {
			input.Version = latest + 1
		} else if input.Version != latest+1 {
			return ErrVersionMismatch
		}
		if err := input.Validate(); err != nil {
			return err
		}
		input.ID = input.DeterministicID()
		input.Status = domain.DefinitionPublished
		input.CreatedAt = now
		if err := tx.UpsertDefinition(ctx, input); err != nil {
			return err
		}
		ev, err := outbox.New(input.TenantID, "booster.definition_published", "definition",
			input.ID, input, now)
		if err != nil {
			return err
		}
		if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		published = input
		return nil
	})
	return published, err
}

// Retire marks a published definition as retired and emits an outbox event.
func (s *Service) Retire(ctx context.Context, tenantID, id string) error {
	now := s.now()
	return s.Store.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.RetireDefinition(ctx, tenantID, id); err != nil {
			return err
		}
		ev, err := outbox.New(tenantID, "booster.definition_retired", "definition", id,
			map[string]string{"id": id}, now)
		if err != nil {
			return err
		}
		return tx.InsertOutboxEvent(ctx, ev)
	})
}

// Get fetches one definition version for a tenant.
func (s *Service) Get(ctx context.Context, tenantID, slug string, version int) (*domain.BoosterDefinition, error) {
	var out *domain.BoosterDefinition
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		out, err = tx.GetDefinition(ctx, tenantID, slug, version)
		return err
	})
	return out, err
}

// List returns all definition versions for a tenant.
func (s *Service) List(ctx context.Context, tenantID string) ([]domain.BoosterDefinition, error) {
	var out []domain.BoosterDefinition
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		out, err = tx.ListDefinitions(ctx, tenantID)
		return err
	})
	return out, err
}

// Package storage defines the single transactional boundary shared by the
// ledger, catalog, campaign and grant services. Every implementation must
// commit all domain writes (and outbox events) atomically in WithTx.
package storage

import (
	"context"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/ledger"
)

type Tx interface {
	ledger.Tx

	// Catalog (versioned, immutable once published).
	UpsertDefinition(ctx context.Context, d domain.BoosterDefinition) error
	GetDefinition(ctx context.Context, tenantID, slug string, version int) (*domain.BoosterDefinition, error)
	LatestDefinitionVersion(ctx context.Context, tenantID, slug string) (int, error)
	ListDefinitions(ctx context.Context, tenantID string) ([]domain.BoosterDefinition, error)
	RetireDefinition(ctx context.Context, tenantID, id string) error

	// Campaigns.
	InsertCampaign(ctx context.Context, c domain.Campaign) error
	GetCampaignForUpdate(ctx context.Context, tenantID, id string) (*domain.Campaign, error)
	UpdateCampaign(ctx context.Context, c domain.Campaign) error
	ListCampaigns(ctx context.Context, tenantID string) ([]domain.Campaign, error)

	// Grants.
	InsertGrant(ctx context.Context, g domain.BoosterGrant) error
	GetGrantForUpdate(ctx context.Context, tenantID, id string) (*domain.BoosterGrant, error)
	GetGrantByActivationKey(ctx context.Context, tenantID, key string) (*domain.BoosterGrant, error)
	UpdateGrant(ctx context.Context, g domain.BoosterGrant) error
	ListGrants(ctx context.Context, tenantID, playerID string) ([]domain.BoosterGrant, error)
}

type Store interface {
	WithTx(ctx context.Context, fn func(Tx) error) error
}

// LedgerAdapter lets ledger.Service use a unified Store without changing
// ledger's narrower Tx interface.
type LedgerAdapter struct {
	Store Store
}

func (a LedgerAdapter) WithTx(ctx context.Context, fn func(ledger.Tx) error) error {
	return a.Store.WithTx(ctx, func(tx Tx) error { return fn(tx) })
}

// Package storage defines the single transactional boundary shared by the
// ledger, catalog, campaign and grant services. Every implementation must
// commit all domain writes (and outbox events) atomically in WithTx.
package storage

import (
	"context"
	"errors"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/outbox"
)

var ErrTraceNotFound = errors.New("decision trace not found")

// Tx is the unified transaction boundary shared by ledger, catalog, campaign, grant and settlement services.
type Tx interface {
	ledger.Tx

	// Accounts (auto-created on first settlement in sorted-ID order).
	GetOrCreateAccount(ctx context.Context, tenantID, accountID, ownerID string,
		wallet ledger.WalletClass, currency string) (*ledger.Account, error)

	// Decision traces (audit).
	InsertDecisionTrace(ctx context.Context, tenantID, roundID, catalogVersion,
		traceHash string, decision []byte) error
	GetDecisionTrace(ctx context.Context, tenantID, roundID string) (string, []byte, error)

	// Outbox relay.
	ListUnpublishedOutbox(ctx context.Context, limit int) ([]outbox.Event, error)
	MarkOutboxPublished(ctx context.Context, eventID string, at time.Time) error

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

// Store opens a unified Tx for all domain writes.
type Store interface {
	WithTx(ctx context.Context, fn func(Tx) error) error
}

// LedgerAdapter lets ledger.Service use a unified Store without changing
// ledger's narrower Tx interface.
// LedgerAdapter adapts a unified Store to ledger.Store without changing ledger's Tx interface.
type LedgerAdapter struct {
	Store Store
}

// WithTx exposes the unified transaction as a ledger.Tx to ledger.Service.
func (a LedgerAdapter) WithTx(ctx context.Context, fn func(ledger.Tx) error) error {
	return a.Store.WithTx(ctx, func(tx Tx) error { return fn(tx) })
}

// Package memory provides a transactional in-memory implementation of
// storage.Store for deterministic unit, invariant, and concurrency tests.
// Serialising transactions under one mutex models PostgreSQL row locking at
// the service level; PG-specific FOR UPDATE behaviour is tested in integration.
package memory

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/security"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

type decisionTrace struct {
	catalogVersion string
	traceHash      string
	decision       []byte
}

// Store is an in-memory transactional implementation of storage.Store for fast invariant tests.
type Store struct {
	mu          sync.Mutex
	accounts    map[string]ledger.Account
	postings    []ledger.Posting
	events      []outbox.Event
	idem        map[string]ledger.IdempotencyRecord
	txByID      map[string]ledger.IdempotencyRecord
	definitions map[string]domain.BoosterDefinition // key: tenant\0slug\0version
	campaigns   map[string]domain.Campaign          // key: tenant\0id
	grants      map[string]domain.BoosterGrant      // key: tenant\0id
	activations map[string]string                   // key: tenant\0activation_key -> grant key
	traces      map[string]decisionTrace            // key: tenant\0round_id
	published   map[string]time.Time                // outbox event_id -> published_at
}

// New creates an empty in-memory Store.
func New() *Store {
	return &Store{
		accounts:    make(map[string]ledger.Account),
		idem:        make(map[string]ledger.IdempotencyRecord),
		txByID:      make(map[string]ledger.IdempotencyRecord),
		definitions: make(map[string]domain.BoosterDefinition),
		campaigns:   make(map[string]domain.Campaign),
		grants:      make(map[string]domain.BoosterGrant),
		activations: make(map[string]string),
		traces:      make(map[string]decisionTrace),
		published:   make(map[string]time.Time),
	}
}

func key(parts ...string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += "\x00"
		}
		out += p
	}
	return out
}

// Seed inserts an account directly for test setup.
func (s *Store) Seed(acc ledger.Account) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[key(acc.TenantID, acc.ID)] = acc
}

// WithTx serialises transactions under one mutex and discards staged writes on error.
func (s *Store) WithTx(_ context.Context, fn func(storage.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	t := &tx{
		store:       s,
		accounts:    make(map[string]ledger.Account),
		idem:        make(map[string]ledger.IdempotencyRecord),
		txByID:      make(map[string]ledger.IdempotencyRecord),
		definitions: make(map[string]domain.BoosterDefinition),
		campaigns:   make(map[string]domain.Campaign),
		grants:      make(map[string]domain.BoosterGrant),
		activations: make(map[string]string),
		traces:      make(map[string]decisionTrace),
		published:   make(map[string]time.Time),
	}
	if err := fn(t); err != nil {
		return err // staged changes discarded
	}
	for k, v := range t.accounts {
		s.accounts[k] = v
	}
	for k, v := range t.idem {
		s.idem[k] = v
	}
	for k, v := range t.txByID {
		s.txByID[k] = v
	}
	for k, v := range t.definitions {
		s.definitions[k] = v
	}
	for k, v := range t.campaigns {
		s.campaigns[k] = v
	}
	for k, v := range t.grants {
		s.grants[k] = v
	}
	for k, v := range t.activations {
		s.activations[k] = v
	}
	for k, v := range t.traces {
		s.traces[k] = v
	}
	for k, v := range t.published {
		s.published[k] = v
	}
	s.postings = append(s.postings, t.postings...)
	s.events = append(s.events, t.events...)
	return nil
}

// Snapshot accessors are safe to inspect after concurrent calls.
// Accounts returns a race-safe snapshot of all accounts.
func (s *Store) Accounts() []ledger.Account {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ledger.Account, 0, len(s.accounts))
	for _, a := range s.accounts {
		out = append(out, a)
	}
	return out
}

// Postings returns a race-safe snapshot of all postings.
func (s *Store) Postings() []ledger.Posting {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ledger.Posting(nil), s.postings...)
}

// Events returns a race-safe snapshot of all outbox events.
func (s *Store) Events() []outbox.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]outbox.Event(nil), s.events...)
}

// Definitions returns all definitions sorted by slug and version.
func (s *Store) Definitions() []domain.BoosterDefinition {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.BoosterDefinition, 0, len(s.definitions))
	for _, d := range s.definitions {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Slug != out[j].Slug {
			return out[i].Slug < out[j].Slug
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// Campaigns returns a snapshot of all campaigns.
func (s *Store) Campaigns() []domain.Campaign {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Campaign, 0, len(s.campaigns))
	for _, c := range s.campaigns {
		out = append(out, c)
	}
	return out
}

// Grants returns a snapshot of all grants.
func (s *Store) Grants() []domain.BoosterGrant {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.BoosterGrant, 0, len(s.grants))
	for _, g := range s.grants {
		out = append(out, g)
	}
	return out
}

type tx struct {
	store       *Store
	accounts    map[string]ledger.Account
	postings    []ledger.Posting
	events      []outbox.Event
	idem        map[string]ledger.IdempotencyRecord
	txByID      map[string]ledger.IdempotencyRecord
	definitions map[string]domain.BoosterDefinition
	campaigns   map[string]domain.Campaign
	grants      map[string]domain.BoosterGrant
	activations map[string]string
	traces      map[string]decisionTrace
	published   map[string]time.Time
}

// --- ledger.Tx ---

func (t *tx) GetAccountForUpdate(_ context.Context, tenantID, accountID string) (*ledger.Account, error) {
	k := key(tenantID, accountID)
	if a, ok := t.accounts[k]; ok {
		c := a
		return &c, nil
	}
	if a, ok := t.store.accounts[k]; ok {
		c := a
		t.accounts[k] = c
		return &c, nil
	}
	return nil, ledger.ErrAccountNotFound
}

func (t *tx) UpdateAccount(_ context.Context, acc *ledger.Account) error {
	k := key(acc.TenantID, acc.ID)
	cur, ok := t.accounts[k]
	if !ok {
		cur, ok = t.store.accounts[k]
	}
	if !ok {
		return ledger.ErrAccountNotFound
	}
	if acc.Version != cur.Version+1 {
		return fmt.Errorf("%w: expected %d, got %d", ledger.ErrVersionConflict, cur.Version+1, acc.Version)
	}
	t.accounts[k] = *acc
	return nil
}

func (t *tx) GetIdempotencyRecord(_ context.Context, tenantID, k string) (*ledger.IdempotencyRecord, error) {
	if r, ok := t.idem[key(tenantID, k)]; ok {
		return &r, nil
	}
	if r, ok := t.store.idem[key(tenantID, k)]; ok {
		return &r, nil
	}
	return nil, nil
}

func (t *tx) GetTransactionByID(_ context.Context, tenantID, transactionID string) (*ledger.IdempotencyRecord, error) {
	k := key(tenantID, transactionID)
	if r, ok := t.txByID[k]; ok {
		return &r, nil
	}
	if r, ok := t.store.txByID[k]; ok {
		return &r, nil
	}
	return nil, nil
}

func (t *tx) InsertIdempotencyRecord(_ context.Context, rec ledger.IdempotencyRecord) error {
	k := key(rec.TenantID, rec.Key)
	tk := key(rec.TenantID, rec.TransactionID)
	if _, ok := t.idem[k]; ok {
		return ledger.ErrIdempotencyConflict
	}
	if _, ok := t.store.idem[k]; ok {
		return ledger.ErrIdempotencyConflict
	}
	if _, ok := t.txByID[tk]; ok {
		return ledger.ErrIdempotencyConflict
	}
	if _, ok := t.store.txByID[tk]; ok {
		return ledger.ErrIdempotencyConflict
	}
	t.idem[k] = rec
	t.txByID[tk] = rec
	return nil
}

func (t *tx) InsertPostings(_ context.Context, postings []ledger.Posting) error {
	t.postings = append(t.postings, postings...)
	return nil
}

func (t *tx) InsertOutboxEvent(_ context.Context, ev outbox.Event) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	redacted, err := security.DefaultRedactor().RedactEvent(ev)
	if err != nil {
		return err
	}
	t.events = append(t.events, redacted)
	return nil
}

// --- catalog ---

func (t *tx) UpsertDefinition(_ context.Context, d domain.BoosterDefinition) error {
	t.definitions[key(d.TenantID, d.Slug, fmt.Sprint(d.Version))] = d
	return nil
}

func (t *tx) GetDefinition(_ context.Context, tenantID, slug string, version int) (*domain.BoosterDefinition, error) {
	k := key(tenantID, slug, fmt.Sprint(version))
	if d, ok := t.definitions[k]; ok {
		return &d, nil
	}
	if d, ok := t.store.definitions[k]; ok {
		return &d, nil
	}
	return nil, domain.ErrInvalidDefinition
}

func (t *tx) LatestDefinitionVersion(_ context.Context, tenantID, slug string) (int, error) {
	max := 0
	for _, d := range t.definitions {
		if d.TenantID == tenantID && d.Slug == slug && d.Version > max {
			max = d.Version
		}
	}
	for _, d := range t.store.definitions {
		if d.TenantID == tenantID && d.Slug == slug && d.Version > max {
			max = d.Version
		}
	}
	return max, nil
}

func (t *tx) ListDefinitions(_ context.Context, tenantID string) ([]domain.BoosterDefinition, error) {
	seen := make(map[string]domain.BoosterDefinition)
	for _, d := range t.store.definitions {
		if d.TenantID == tenantID {
			seen[d.ID] = d
		}
	}
	for _, d := range t.definitions {
		if d.TenantID == tenantID {
			seen[d.ID] = d
		}
	}
	out := make([]domain.BoosterDefinition, 0, len(seen))
	for _, d := range seen {
		out = append(out, d)
	}
	return out, nil
}

func (t *tx) RetireDefinition(ctx context.Context, tenantID, id string) error {
	for _, d := range t.store.definitions {
		if d.TenantID == tenantID && d.ID == id {
			d.Status = domain.DefinitionRetired
			return t.UpsertDefinition(ctx, d)
		}
	}
	for _, d := range t.definitions {
		if d.TenantID == tenantID && d.ID == id {
			d.Status = domain.DefinitionRetired
			return t.UpsertDefinition(ctx, d)
		}
	}
	return domain.ErrInvalidDefinition
}

// --- campaigns ---

func (t *tx) InsertCampaign(_ context.Context, c domain.Campaign) error {
	k := key(c.TenantID, c.ID)
	if _, ok := t.campaigns[k]; ok {
		return domain.ErrInvalidCampaign
	}
	if _, ok := t.store.campaigns[k]; ok {
		return domain.ErrInvalidCampaign
	}
	t.campaigns[k] = c
	return nil
}

func (t *tx) GetCampaignForUpdate(_ context.Context, tenantID, id string) (*domain.Campaign, error) {
	k := key(tenantID, id)
	if c, ok := t.campaigns[k]; ok {
		cp := c
		return &cp, nil
	}
	if c, ok := t.store.campaigns[k]; ok {
		cp := c
		t.campaigns[k] = cp
		return &cp, nil
	}
	return nil, domain.ErrInvalidCampaign
}

func (t *tx) UpdateCampaign(_ context.Context, c domain.Campaign) error {
	k := key(c.TenantID, c.ID)
	cur, ok := t.campaigns[k]
	if !ok {
		cur, ok = t.store.campaigns[k]
	}
	if !ok {
		return domain.ErrInvalidCampaign
	}
	if c.Version != cur.Version+1 {
		return fmt.Errorf("%w: campaign expected %d, got %d", ledger.ErrVersionConflict, cur.Version+1, c.Version)
	}
	t.campaigns[k] = c
	return nil
}

func (t *tx) ListCampaigns(_ context.Context, tenantID string) ([]domain.Campaign, error) {
	seen := make(map[string]domain.Campaign)
	for _, c := range t.store.campaigns {
		if c.TenantID == tenantID {
			seen[c.ID] = c
		}
	}
	for _, c := range t.campaigns {
		if c.TenantID == tenantID {
			seen[c.ID] = c
		}
	}
	out := make([]domain.Campaign, 0, len(seen))
	for _, c := range seen {
		out = append(out, c)
	}
	return out, nil
}

// --- grants ---

func (t *tx) InsertGrant(_ context.Context, g domain.BoosterGrant) error {
	k := key(g.TenantID, g.ID)
	ak := key(g.TenantID, g.ActivationKey)
	if _, ok := t.grants[k]; ok {
		return domain.ErrInvalidGrant
	}
	if _, ok := t.store.grants[k]; ok {
		return domain.ErrInvalidGrant
	}
	if _, ok := t.activations[ak]; ok {
		return domain.ErrActivationConflict
	}
	if _, ok := t.store.activations[ak]; ok {
		return domain.ErrActivationConflict
	}
	t.grants[k] = g
	t.activations[ak] = k
	return nil
}

func (t *tx) GetGrantForUpdate(_ context.Context, tenantID, id string) (*domain.BoosterGrant, error) {
	k := key(tenantID, id)
	if g, ok := t.grants[k]; ok {
		cp := g
		return &cp, nil
	}
	if g, ok := t.store.grants[k]; ok {
		cp := g
		t.grants[k] = cp
		return &cp, nil
	}
	return nil, domain.ErrInvalidGrant
}

func (t *tx) GetGrantByActivationKey(_ context.Context, tenantID, activationKey string) (*domain.BoosterGrant, error) {
	ak := key(tenantID, activationKey)
	gk, ok := t.activations[ak]
	if !ok {
		gk, ok = t.store.activations[ak]
	}
	if !ok {
		return nil, nil
	}
	if g, ok := t.grants[gk]; ok {
		cp := g
		return &cp, nil
	}
	if g, ok := t.store.grants[gk]; ok {
		cp := g
		return &cp, nil
	}
	return nil, nil
}

func (t *tx) UpdateGrant(_ context.Context, g domain.BoosterGrant) error {
	k := key(g.TenantID, g.ID)
	cur, ok := t.grants[k]
	if !ok {
		cur, ok = t.store.grants[k]
	}
	if !ok {
		return domain.ErrInvalidGrant
	}
	if g.Version != cur.Version+1 {
		return fmt.Errorf("%w: grant expected %d, got %d", ledger.ErrVersionConflict, cur.Version+1, g.Version)
	}
	t.grants[k] = g
	return nil
}

func (t *tx) ListGrants(_ context.Context, tenantID, playerID string) ([]domain.BoosterGrant, error) {
	seen := make(map[string]domain.BoosterGrant)
	for _, g := range t.store.grants {
		if g.TenantID == tenantID && (playerID == "" || g.PlayerID == playerID) {
			seen[g.ID] = g
		}
	}
	for _, g := range t.grants {
		if g.TenantID == tenantID && (playerID == "" || g.PlayerID == playerID) {
			seen[g.ID] = g
		}
	}
	out := make([]domain.BoosterGrant, 0, len(seen))
	for _, g := range seen {
		out = append(out, g)
	}
	return out, nil
}

// --- accounts, traces and outbox relay (storage.Tx) ---

func (t *tx) GetOrCreateAccount(_ context.Context, tenantID, accountID, ownerID string,
	wallet ledger.WalletClass, currency string) (*ledger.Account, error) {
	k := key(tenantID, accountID)
	if a, ok := t.accounts[k]; ok {
		cp := a
		return &cp, nil
	}
	if a, ok := t.store.accounts[k]; ok {
		cp := a
		t.accounts[k] = cp
		return &cp, nil
	}
	a := ledger.Account{
		ID: accountID, TenantID: tenantID, OwnerID: ownerID,
		Wallet: wallet, Currency: currency, Balance: 0,
	}
	t.accounts[k] = a
	return &a, nil
}

func (t *tx) InsertDecisionTrace(_ context.Context, tenantID, roundID, catalogVersion,
	traceHash string, decision []byte) error {
	k := key(tenantID, roundID)
	if existing, ok := t.traces[k]; ok && existing.traceHash != traceHash {
		return fmt.Errorf("decision trace conflict for %s", k)
	}
	if existing, ok := t.store.traces[k]; ok && existing.traceHash != traceHash {
		return fmt.Errorf("decision trace conflict for %s", k)
	}
	t.traces[k] = decisionTrace{catalogVersion, traceHash, append([]byte(nil), decision...)}
	return nil
}

func (t *tx) GetDecisionTrace(_ context.Context, tenantID, roundID string) (string, []byte, error) {
	k := key(tenantID, roundID)
	tr, ok := t.traces[k]
	if !ok {
		tr, ok = t.store.traces[k]
	}
	if !ok {
		return "", nil, storage.ErrTraceNotFound
	}
	return tr.traceHash, append([]byte(nil), tr.decision...), nil
}

func (t *tx) ListUnpublishedOutbox(_ context.Context, limit int) ([]outbox.Event, error) {
	seen := make(map[string]outbox.Event)
	for _, ev := range t.store.events {
		seen[ev.EventID] = ev
	}
	for _, ev := range t.events {
		seen[ev.EventID] = ev
	}
	out := make([]outbox.Event, 0, len(seen))
	for _, ev := range seen {
		if _, ok := t.published[ev.EventID]; ok {
			continue
		}
		if _, ok := t.store.published[ev.EventID]; ok {
			continue
		}
		out = append(out, ev)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OccurredAt.Before(out[j].OccurredAt) })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (t *tx) MarkOutboxPublished(_ context.Context, eventID string, at time.Time) error {
	t.published[eventID] = at
	return nil
}

var _ storage.Store = (*Store)(nil)
var _ storage.Tx = (*tx)(nil)

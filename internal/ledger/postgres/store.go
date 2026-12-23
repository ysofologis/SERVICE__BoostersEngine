// Package postgres implements storage.Store on PostgreSQL using row locking
// (FOR UPDATE) plus optimistic version checks, with postings, grants, campaign
// budget and outbox events committed in the same transaction.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/security"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

// Store implements storage.Store on PostgreSQL with row locking and optimistic version checks.
type Store struct {
	Pool *pgxpool.Pool
}

// New opens a pgxpool and verifies connectivity.
func New(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

// Close releases the underlying connection pool.
func (s *Store) Close() { s.Pool.Close() }

// WithTx runs fn inside one database transaction and commits on success.
func (s *Store) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(&pgTx{tx: tx}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type pgTx struct{ tx pgx.Tx }

// --- ledger.Tx ---

const selectAccount = `SELECT id, tenant_id, owner_id, wallet_class, currency,
    balance_minor, version, updated_at FROM accounts
    WHERE tenant_id = $1 AND id = $2 FOR UPDATE`

func (t *pgTx) GetAccountForUpdate(ctx context.Context, tenantID, accountID string) (*ledger.Account, error) {
	var a ledger.Account
	var wallet string
	err := t.tx.QueryRow(ctx, selectAccount, tenantID, accountID).Scan(
		&a.ID, &a.TenantID, &a.OwnerID, &wallet, &a.Currency,
		&a.Balance, &a.Version, &a.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ledger.ErrAccountNotFound
	}
	if err != nil {
		return nil, err
	}
	a.Wallet = ledger.WalletClass(wallet)
	return &a, nil
}

func (t *pgTx) UpdateAccount(ctx context.Context, acc *ledger.Account) error {
	const q = `UPDATE accounts SET balance_minor = $1, version = version + 1, updated_at = $2
        WHERE tenant_id = $3 AND id = $4 AND version = $5`
	tag, err := t.tx.Exec(ctx, q, acc.Balance, acc.UpdatedAt, acc.TenantID, acc.ID, acc.Version-1)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: account %s", ledger.ErrVersionConflict, acc.ID)
	}
	return nil
}

func (t *pgTx) GetIdempotencyRecord(ctx context.Context, tenantID, key string) (*ledger.IdempotencyRecord, error) {
	const q = `SELECT tenant_id, key, transaction_id, request_hash, created_at
        FROM idempotency_keys WHERE tenant_id = $1 AND key = $2`
	var r ledger.IdempotencyRecord
	err := t.tx.QueryRow(ctx, q, tenantID, key).Scan(
		&r.TenantID, &r.Key, &r.TransactionID, &r.RequestHash, &r.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (t *pgTx) GetTransactionByID(ctx context.Context, tenantID, transactionID string) (*ledger.IdempotencyRecord, error) {
	const q = `SELECT tenant_id, key, transaction_id, request_hash, created_at
        FROM idempotency_keys WHERE tenant_id = $1 AND transaction_id = $2`
	var r ledger.IdempotencyRecord
	err := t.tx.QueryRow(ctx, q, tenantID, transactionID).Scan(
		&r.TenantID, &r.Key, &r.TransactionID, &r.RequestHash, &r.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (t *pgTx) InsertIdempotencyRecord(ctx context.Context, rec ledger.IdempotencyRecord) error {
	const q = `INSERT INTO idempotency_keys (tenant_id, key, transaction_id, request_hash, created_at)
        VALUES ($1, $2, $3, $4, $5)`
	_, err := t.tx.Exec(ctx, q, rec.TenantID, rec.Key, rec.TransactionID, rec.RequestHash, rec.CreatedAt)
	return err
}

func (t *pgTx) InsertPostings(ctx context.Context, postings []ledger.Posting) error {
	const q = `INSERT INTO postings (id, tenant_id, transaction_id, account_id, wallet_class,
        currency, amount_minor, reason, idempotency_key, round_id, created_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`
	for _, p := range postings {
		_, err := t.tx.Exec(ctx, q, p.ID, p.TenantID, p.TransactionID, p.AccountID,
			string(p.Wallet), p.Currency, p.Amount, string(p.Reason),
			p.IdempotencyKey, p.RoundID, p.CreatedAt)
		if err != nil {
			return err
		}
	}
	return nil
}

func (t *pgTx) InsertOutboxEvent(ctx context.Context, ev outbox.Event) error {
	redacted, err := security.DefaultRedactor().RedactEvent(ev)
	if err != nil {
		return err
	}
	const q = `INSERT INTO outbox_events (event_id, tenant_id, occurred_at, schema_version,
        aggregate_type, aggregate_id, event_type, payload)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`
	_, err = t.tx.Exec(ctx, q, redacted.EventID, redacted.TenantID, redacted.OccurredAt,
		redacted.SchemaVersion, redacted.AggregateType, redacted.AggregateID,
		redacted.EventType, []byte(redacted.Payload))
	return err
}

// --- catalog ---

const selectDefinition = `SELECT id, tenant_id, slug, version, type, params, eligibility,
    stacking_group, priority, cost_minor, status, created_at FROM booster_definitions`

func scanDefinition(row pgx.Row) (*domain.BoosterDefinition, error) {
	var d domain.BoosterDefinition
	var typ, status string
	var params, elig []byte
	err := row.Scan(&d.ID, &d.TenantID, &d.Slug, &d.Version, &typ, &params, &elig,
		&d.StackingGroup, &d.Priority, &d.CostMinor, &status, &d.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrInvalidDefinition
	}
	if err != nil {
		return nil, err
	}
	d.Type = domain.BoosterType(typ)
	d.Status = domain.DefinitionStatus(status)
	if err := json.Unmarshal(params, &d.Params); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(elig, &d.Eligibility); err != nil {
		return nil, err
	}
	return &d, nil
}

func (t *pgTx) UpsertDefinition(ctx context.Context, d domain.BoosterDefinition) error {
	params, err := json.Marshal(d.Params)
	if err != nil {
		return err
	}
	elig, err := json.Marshal(d.Eligibility)
	if err != nil {
		return err
	}
	const q = `INSERT INTO booster_definitions (id, tenant_id, slug, version, type, params,
        eligibility, stacking_group, priority, cost_minor, status, created_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
        ON CONFLICT (tenant_id, slug, version) DO UPDATE SET
            status = EXCLUDED.status, updated_at = now()`
	_, err = t.tx.Exec(ctx, q, d.ID, d.TenantID, d.Slug, d.Version, string(d.Type),
		params, elig, d.StackingGroup, d.Priority, d.CostMinor, string(d.Status), d.CreatedAt)
	return err
}

func (t *pgTx) GetDefinition(ctx context.Context, tenantID, slug string, version int) (*domain.BoosterDefinition, error) {
	return scanDefinition(t.tx.QueryRow(ctx, selectDefinition+
		` WHERE tenant_id=$1 AND slug=$2 AND version=$3`, tenantID, slug, version))
}

func (t *pgTx) LatestDefinitionVersion(ctx context.Context, tenantID, slug string) (int, error) {
	var v int
	err := t.tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM booster_definitions WHERE tenant_id=$1 AND slug=$2`,
		tenantID, slug).Scan(&v)
	return v, err
}

func (t *pgTx) ListDefinitions(ctx context.Context, tenantID string) ([]domain.BoosterDefinition, error) {
	rows, err := t.tx.Query(ctx, selectDefinition+` WHERE tenant_id=$1 ORDER BY slug, version`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.BoosterDefinition, 0)
	for rows.Next() {
		d, err := scanDefinition(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *d)
	}
	return out, rows.Err()
}

func (t *pgTx) RetireDefinition(ctx context.Context, tenantID, id string) error {
	tag, err := t.tx.Exec(ctx,
		`UPDATE booster_definitions SET status='RETIRED', updated_at=now()
         WHERE tenant_id=$1 AND id=$2 AND status='PUBLISHED'`, tenantID, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrInvalidDefinition
	}
	return nil
}

// --- campaigns ---

const selectCampaign = `SELECT id, tenant_id, name, definition_ids, targeting,
    budget_minor, spent_minor, starts_at, ends_at, status, version, created_at FROM campaigns`

func scanCampaign(row pgx.Row) (*domain.Campaign, error) {
	var c domain.Campaign
	var defIDs, targeting []byte
	var status string
	err := row.Scan(&c.ID, &c.TenantID, &c.Name, &defIDs, &targeting,
		&c.BudgetMinor, &c.SpentMinor, &c.StartsAt, &c.EndsAt, &status, &c.Version, &c.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrInvalidCampaign
	}
	if err != nil {
		return nil, err
	}
	c.Status = domain.CampaignStatus(status)
	if err := json.Unmarshal(defIDs, &c.DefinitionIDs); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(targeting, &c.Targeting); err != nil {
		return nil, err
	}
	return &c, nil
}

func (t *pgTx) InsertCampaign(ctx context.Context, c domain.Campaign) error {
	defIDs, err := json.Marshal(c.DefinitionIDs)
	if err != nil {
		return err
	}
	targeting, err := json.Marshal(c.Targeting)
	if err != nil {
		return err
	}
	const q = `INSERT INTO campaigns (id, tenant_id, name, definition_ids, targeting,
        budget_minor, spent_minor, starts_at, ends_at, status, version, created_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`
	_, err = t.tx.Exec(ctx, q, c.ID, c.TenantID, c.Name, defIDs, targeting,
		c.BudgetMinor, c.SpentMinor, c.StartsAt, c.EndsAt, string(c.Status), c.Version, c.CreatedAt)
	return err
}

func (t *pgTx) GetCampaignForUpdate(ctx context.Context, tenantID, id string) (*domain.Campaign, error) {
	return scanCampaign(t.tx.QueryRow(ctx, selectCampaign+
		` WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenantID, id))
}

func (t *pgTx) UpdateCampaign(ctx context.Context, c domain.Campaign) error {
	defIDs, err := json.Marshal(c.DefinitionIDs)
	if err != nil {
		return err
	}
	targeting, err := json.Marshal(c.Targeting)
	if err != nil {
		return err
	}
	const q = `UPDATE campaigns SET name=$3, definition_ids=$4, targeting=$5,
        budget_minor=$6, spent_minor=$7, starts_at=$8, ends_at=$9, status=$10,
        version=version+1, updated_at=now()
        WHERE tenant_id=$1 AND id=$2 AND version=$11`
	tag, err := t.tx.Exec(ctx, q, c.TenantID, c.ID, c.Name, defIDs, targeting,
		c.BudgetMinor, c.SpentMinor, c.StartsAt, c.EndsAt, string(c.Status), c.Version-1)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: campaign %s", ledger.ErrVersionConflict, c.ID)
	}
	return nil
}

func (t *pgTx) ListCampaigns(ctx context.Context, tenantID string) ([]domain.Campaign, error) {
	rows, err := t.tx.Query(ctx, selectCampaign+` WHERE tenant_id=$1 ORDER BY id`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.Campaign, 0)
	for rows.Next() {
		c, err := scanCampaign(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *c)
	}
	return out, rows.Err()
}

// --- grants ---

const selectGrant = `SELECT id, tenant_id, player_id, definition_id, definition_version,
    campaign_id, activation_key, state, remaining_rounds, cap_minor, spent_minor,
    expires_at, revoked_reason, version, created_at, activated_at FROM booster_grants`

func scanGrant(row pgx.Row) (*domain.BoosterGrant, error) {
	var g domain.BoosterGrant
	var state string
	var reason *string
	err := row.Scan(&g.ID, &g.TenantID, &g.PlayerID, &g.DefinitionID, &g.DefinitionVersion,
		&g.CampaignID, &g.ActivationKey, &state, &g.RemainingRounds, &g.CapMinor,
		&g.SpentMinor, &g.ExpiresAt, &reason, &g.Version, &g.CreatedAt, &g.ActivatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrInvalidGrant
	}
	if err != nil {
		return nil, err
	}
	g.State = domain.GrantState(state)
	if reason != nil {
		g.RevokedReason = *reason
	}
	return &g, nil
}

func (t *pgTx) InsertGrant(ctx context.Context, g domain.BoosterGrant) error {
	const q = `INSERT INTO booster_grants (id, tenant_id, player_id, definition_id,
        definition_version, campaign_id, activation_key, state, remaining_rounds,
        cap_minor, spent_minor, expires_at, revoked_reason, version, created_at, activated_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`
	var reason *string
	if g.RevokedReason != "" {
		reason = &g.RevokedReason
	}
	_, err := t.tx.Exec(ctx, q, g.ID, g.TenantID, g.PlayerID, g.DefinitionID,
		g.DefinitionVersion, g.CampaignID, g.ActivationKey, string(g.State),
		g.RemainingRounds, g.CapMinor, g.SpentMinor, g.ExpiresAt, reason,
		g.Version, g.CreatedAt, g.ActivatedAt)
	return err
}

func (t *pgTx) GetGrantForUpdate(ctx context.Context, tenantID, id string) (*domain.BoosterGrant, error) {
	return scanGrant(t.tx.QueryRow(ctx, selectGrant+
		` WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenantID, id))
}

func (t *pgTx) GetGrantByActivationKey(ctx context.Context, tenantID, activationKey string) (*domain.BoosterGrant, error) {
	g, err := scanGrant(t.tx.QueryRow(ctx, selectGrant+
		` WHERE tenant_id=$1 AND activation_key=$2`, tenantID, activationKey))
	if errors.Is(err, domain.ErrInvalidGrant) {
		return nil, nil
	}
	return g, err
}

func (t *pgTx) UpdateGrant(ctx context.Context, g domain.BoosterGrant) error {
	const q = `UPDATE booster_grants SET state=$3, remaining_rounds=$4, cap_minor=$5,
        spent_minor=$6, expires_at=$7, revoked_reason=$8, version=version+1, updated_at=now()
        WHERE tenant_id=$1 AND id=$2 AND version=$9`
	var reason *string
	if g.RevokedReason != "" {
		reason = &g.RevokedReason
	}
	tag, err := t.tx.Exec(ctx, q, g.TenantID, g.ID, string(g.State), g.RemainingRounds,
		g.CapMinor, g.SpentMinor, g.ExpiresAt, reason, g.Version-1)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: grant %s", ledger.ErrVersionConflict, g.ID)
	}
	return nil
}

func (t *pgTx) ListGrants(ctx context.Context, tenantID, playerID string) ([]domain.BoosterGrant, error) {
	rows, err := t.tx.Query(ctx, selectGrant+
		` WHERE tenant_id=$1 AND ($2='' OR player_id=$2) ORDER BY id`, tenantID, playerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.BoosterGrant, 0)
	for rows.Next() {
		g, err := scanGrant(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *g)
	}
	return out, rows.Err()
}

// --- accounts, traces and outbox relay (storage.Tx) ---

func (t *pgTx) GetOrCreateAccount(ctx context.Context, tenantID, accountID, ownerID string,
	wallet ledger.WalletClass, currency string) (*ledger.Account, error) {
	const ins = `INSERT INTO accounts (id, tenant_id, owner_id, wallet_class, currency, balance_minor)
        VALUES ($1,$2,$3,$4,$5,0) ON CONFLICT (id) DO NOTHING`
	if _, err := t.tx.Exec(ctx, ins, accountID, tenantID, ownerID, string(wallet), currency); err != nil {
		return nil, err
	}
	return t.GetAccountForUpdate(ctx, tenantID, accountID)
}

func (t *pgTx) InsertDecisionTrace(ctx context.Context, tenantID, roundID, catalogVersion,
	traceHash string, decision []byte) error {
	const q = `INSERT INTO decision_traces (tenant_id, round_id, catalog_version, trace_hash, decision_json)
        VALUES ($1,$2,$3,$4,$5)
        ON CONFLICT (tenant_id, round_id) DO NOTHING`
	tag, err := t.tx.Exec(ctx, q, tenantID, roundID, catalogVersion, traceHash, decision)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		var existing string
		if err := t.tx.QueryRow(ctx,
			`SELECT trace_hash FROM decision_traces WHERE tenant_id=$1 AND round_id=$2`,
			tenantID, roundID).Scan(&existing); err != nil {
			return err
		}
		if existing != traceHash {
			return fmt.Errorf("decision trace conflict for %s:%s", tenantID, roundID)
		}
	}
	return nil
}

func (t *pgTx) GetDecisionTrace(ctx context.Context, tenantID, roundID string) (string, []byte, error) {
	var hash string
	var decision []byte
	err := t.tx.QueryRow(ctx,
		`SELECT trace_hash, decision_json FROM decision_traces WHERE tenant_id=$1 AND round_id=$2`,
		tenantID, roundID).Scan(&hash, &decision)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, storage.ErrTraceNotFound
	}
	return hash, decision, err
}

const selectOutbox = `SELECT event_id, tenant_id, occurred_at, schema_version,
    aggregate_type, aggregate_id, event_type, payload FROM outbox_events`

func scanOutbox(row pgx.Row) (outbox.Event, error) {
	var ev outbox.Event
	var payload []byte
	err := row.Scan(&ev.EventID, &ev.TenantID, &ev.OccurredAt, &ev.SchemaVersion,
		&ev.AggregateType, &ev.AggregateID, &ev.EventType, &payload)
	if err != nil {
		return outbox.Event{}, err
	}
	ev.Payload = payload
	return ev, nil
}

func (t *pgTx) ListUnpublishedOutbox(ctx context.Context, limit int) ([]outbox.Event, error) {
	rows, err := t.tx.Query(ctx, selectOutbox+
		` WHERE published_at IS NULL ORDER BY occurred_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]outbox.Event, 0)
	for rows.Next() {
		ev, err := scanOutbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (t *pgTx) MarkOutboxPublished(ctx context.Context, eventID string, at time.Time) error {
	_, err := t.tx.Exec(ctx,
		`UPDATE outbox_events SET published_at=$2 WHERE event_id=$1 AND published_at IS NULL`,
		eventID, at)
	return err
}

var (
	_ storage.Store = (*Store)(nil)
	_ storage.Tx    = (*pgTx)(nil)
)

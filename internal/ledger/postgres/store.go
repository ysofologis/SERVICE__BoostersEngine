// Package postgres implements ledger.Store on PostgreSQL using row locking
// (FOR UPDATE) plus optimistic version checks, with postings and outbox events
// committed in the same transaction.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/outbox"
)

type Store struct {
	Pool *pgxpool.Pool
}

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

func (s *Store) Close() { s.Pool.Close() }

func (s *Store) WithTx(ctx context.Context, fn func(ledger.Tx) error) error {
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
	const q = `INSERT INTO outbox_events (event_id, tenant_id, occurred_at, schema_version,
        aggregate_type, aggregate_id, event_type, payload)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`
	_, err := t.tx.Exec(ctx, q, ev.EventID, ev.TenantID, ev.OccurredAt,
		ev.SchemaVersion, ev.AggregateType, ev.AggregateID, ev.EventType, []byte(ev.Payload))
	return err
}

var (
	_ ledger.Store = (*Store)(nil)
	_ ledger.Tx    = (*pgTx)(nil)
)

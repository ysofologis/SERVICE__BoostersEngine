// Package memory provides a transactional in-memory implementation of
// ledger.Store for deterministic unit, invariant, and concurrency tests.
// Serialising transactions under one mutex models PostgreSQL row locking at
// the service level; PG-specific FOR UPDATE behaviour is tested in integration.
package memory

import (
	"context"
	"fmt"
	"sync"

	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/outbox"
)

type Store struct {
	mu       sync.Mutex
	accounts map[string]ledger.Account
	postings []ledger.Posting
	events   []outbox.Event
	idem     map[string]ledger.IdempotencyRecord
	txByID   map[string]ledger.IdempotencyRecord
}

func New() *Store {
	return &Store{
		accounts: make(map[string]ledger.Account),
		idem:     make(map[string]ledger.IdempotencyRecord),
		txByID:   make(map[string]ledger.IdempotencyRecord),
	}
}

func key(tenant, id string) string { return tenant + "\x00" + id }

func (s *Store) Seed(acc ledger.Account) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[key(acc.TenantID, acc.ID)] = acc
}

func (s *Store) WithTx(_ context.Context, fn func(ledger.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	t := &tx{
		store:    s,
		accounts: make(map[string]ledger.Account),
		idem:     make(map[string]ledger.IdempotencyRecord),
		txByID:   make(map[string]ledger.IdempotencyRecord),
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
	s.postings = append(s.postings, t.postings...)
	s.events = append(s.events, t.events...)
	return nil
}

// Accounts returns a snapshot safe to inspect after concurrent calls.
func (s *Store) Accounts() []ledger.Account {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ledger.Account, 0, len(s.accounts))
	for _, a := range s.accounts {
		out = append(out, a)
	}
	return out
}

func (s *Store) Postings() []ledger.Posting {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ledger.Posting(nil), s.postings...)
}

func (s *Store) Events() []outbox.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]outbox.Event(nil), s.events...)
}

type tx struct {
	store    *Store
	accounts map[string]ledger.Account
	postings []ledger.Posting
	events   []outbox.Event
	idem     map[string]ledger.IdempotencyRecord
	txByID   map[string]ledger.IdempotencyRecord
}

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
	t.events = append(t.events, ev)
	return nil
}

var _ ledger.Store = (*Store)(nil)

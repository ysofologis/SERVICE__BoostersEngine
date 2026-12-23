package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/ysofologis/web3_boosters/internal/outbox"
)

// Tx is the unit of atomicity: postings, account updates, idempotency record
// and outbox event are written together or not at all.
// Tx is the atomic persistence boundary for accounts, postings, idempotency and outbox events.
type Tx interface {
	GetAccountForUpdate(ctx context.Context, tenantID, accountID string) (*Account, error)
	UpdateAccount(ctx context.Context, acc *Account) error
	GetIdempotencyRecord(ctx context.Context, tenantID, key string) (*IdempotencyRecord, error)
	GetTransactionByID(ctx context.Context, tenantID, transactionID string) (*IdempotencyRecord, error)
	InsertIdempotencyRecord(ctx context.Context, rec IdempotencyRecord) error
	InsertPostings(ctx context.Context, postings []Posting) error
	InsertOutboxEvent(ctx context.Context, ev outbox.Event) error
}

// Store opens a Tx for one atomic unit of work.
type Store interface {
	WithTx(ctx context.Context, fn func(Tx) error) error
}

// Service applies balanced ledger transactions with idempotency and outbox commit.
type Service struct {
	Store Store
	Now   func() time.Time
}

// NewService creates a ledger Service over the given Store.
func NewService(store Store) *Service {
	return &Service{Store: store, Now: time.Now}
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// Post atomically validates, evaluates solvency, applies balanced entries,
// and writes the outbox event. Calling again with the same idempotency key and
// identical request is a safe replay (I3); a differing request is rejected.
// Post validates, locks accounts in sorted order, re-checks idempotency and commits postings plus outbox atomically.
func (s *Service) Post(ctx context.Context, tx Transaction) (Result, error) {
	if err := ValidateTransaction(tx); err != nil {
		return Result{}, err
	}
	reqHash, err := requestHash(tx)
	if err != nil {
		return Result{}, err
	}
	now := s.now()
	var result Result

	err = s.Store.WithTx(ctx, func(t Tx) error {
		existing, err := t.GetIdempotencyRecord(ctx, tx.TenantID, tx.IdempotencyKey)
		if err != nil {
			return err
		}
		if existing != nil {
			if existing.TransactionID != tx.TransactionID || existing.RequestHash != reqHash {
				return ErrIdempotencyConflict
			}
			result = Result{TransactionID: tx.TransactionID, Replayed: true}
			return nil
		}
		// A different idempotency key must not replay or duplicate an already
		// committed TransactionID (duplicate provider callback with a fresh key).
		byTx, err := t.GetTransactionByID(ctx, tx.TenantID, tx.TransactionID)
		if err != nil {
			return err
		}
		if byTx != nil {
			if byTx.Key != tx.IdempotencyKey || byTx.RequestHash != reqHash {
				return ErrIdempotencyConflict
			}
			result = Result{TransactionID: tx.TransactionID, Replayed: true}
			return nil
		}

		// Aggregate deltas per account, then lock accounts in sorted order to
		// prevent deadlocks between concurrent transactions touching the same pair.
		deltas := make(map[string]int64)
		for _, e := range tx.Entries {
			deltas[e.AccountID] += e.Amount
		}
		order := make([]string, 0, len(deltas))
		for id := range deltas {
			order = append(order, id)
		}
		sort.Strings(order)
		locked := make([]*Account, 0, len(order))
		for _, id := range order {
			acc, err := t.GetAccountForUpdate(ctx, tx.TenantID, id)
			if err != nil {
				return err
			}
			locked = append(locked, acc)
		}

		// Re-check after acquiring row locks: a concurrent transaction with the
		// same TransactionID may have committed while we waited for the lock.
		afterKey, err := t.GetIdempotencyRecord(ctx, tx.TenantID, tx.IdempotencyKey)
		if err != nil {
			return err
		}
		afterTx, err := t.GetTransactionByID(ctx, tx.TenantID, tx.TransactionID)
		if err != nil {
			return err
		}
		committed := afterTx
		if committed == nil {
			committed = afterKey
		}
		if committed != nil {
			if committed.TransactionID != tx.TransactionID || committed.Key != tx.IdempotencyKey || committed.RequestHash != reqHash {
				return ErrIdempotencyConflict
			}
			result = Result{TransactionID: tx.TransactionID, Replayed: true}
			return nil
		}

		updated := make([]Account, 0, len(locked))
		for _, acc := range locked {
			next := acc.Balance + deltas[acc.ID]
			if next < 0 {
				return fmt.Errorf("%w: account %s balance %d + %d", ErrInsufficientFunds, acc.ID, acc.Balance, deltas[acc.ID])
			}
			acc.Balance = next
			acc.Version++
			acc.UpdatedAt = now
			if err := t.UpdateAccount(ctx, acc); err != nil {
				return err
			}
			updated = append(updated, *acc)
		}

		postings := make([]Posting, 0, len(tx.Entries))
		for i, e := range tx.Entries {
			postings = append(postings, Posting{
				ID:             tx.TenantID + ":" + tx.TransactionID + ":" + strconv.Itoa(i),
				TenantID:       tx.TenantID,
				TransactionID:  tx.TransactionID,
				AccountID:      e.AccountID,
				Wallet:         e.Wallet,
				Currency:       e.Currency,
				Amount:         e.Amount,
				Reason:         e.Reason,
				IdempotencyKey: tx.IdempotencyKey,
				RoundID:        tx.RoundID,
				CreatedAt:      now,
			})
		}
		if err := CheckConservation(postings); err != nil {
			return err
		}
		if err := CheckPostingRules(postings); err != nil {
			return err
		}
		if err := CheckSolvency(updated); err != nil {
			return err
		}

		if err := t.InsertPostings(ctx, postings); err != nil {
			return err
		}
		ev, err := outbox.New(tx.TenantID, "ledger.transaction_posted", "transaction",
			tx.TransactionID, map[string]any{
				"transaction_id":  tx.TransactionID,
				"idempotency_key": tx.IdempotencyKey,
				"round_id":        tx.RoundID,
				"postings":        postings,
			}, now)
		if err != nil {
			return err
		}
		if err := t.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		rec := IdempotencyRecord{
			TenantID:      tx.TenantID,
			Key:           tx.IdempotencyKey,
			TransactionID: tx.TransactionID,
			RequestHash:   reqHash,
			CreatedAt:     now,
		}
		if err := t.InsertIdempotencyRecord(ctx, rec); err != nil {
			return err
		}

		ids := make([]string, len(postings))
		for i, p := range postings {
			ids[i] = p.ID
		}
		result = Result{TransactionID: tx.TransactionID, Committed: true, PostingIDs: ids}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	return result, nil
}

func requestHash(tx Transaction) (string, error) {
	// Canonical representation of every field that affects the accounting result.
	b, err := json.Marshal(struct {
		TenantID      string
		TransactionID string
		RoundID       string
		Entries       []Entry
	}{tx.TenantID, tx.TransactionID, tx.RoundID, tx.Entries})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

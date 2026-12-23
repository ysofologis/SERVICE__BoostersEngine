package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/ledger/memory"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

func fixture() (*memory.Store, *ledger.Service) {
	s := memory.New()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	svc := ledger.NewService(storage.LedgerAdapter{Store: s})
	svc.Now = func() time.Time { return now }
	s.Seed(ledger.Account{ID: "t1:p1:REAL:EUR", TenantID: "t1", OwnerID: "p1",
		Wallet: ledger.WalletReal, Currency: "EUR", Balance: 10000})
	s.Seed(ledger.Account{ID: "t1:p1:BONUS:EUR", TenantID: "t1", OwnerID: "p1",
		Wallet: ledger.WalletBonus, Currency: "EUR", Balance: 2000})
	s.Seed(ledger.Account{ID: "t1:p2:REAL:EUR", TenantID: "t1", OwnerID: "p2",
		Wallet: ledger.WalletReal, Currency: "EUR", Balance: 5000})
	s.Seed(ledger.Account{ID: "t1:HOUSE:REAL:EUR", TenantID: "t1", OwnerID: "HOUSE",
		Wallet: ledger.WalletReal, Currency: "EUR", Balance: 500000})
	s.Seed(ledger.Account{ID: "t2:p1:REAL:EUR", TenantID: "t2", OwnerID: "p1",
		Wallet: ledger.WalletReal, Currency: "EUR", Balance: 3000})
	return s, svc
}

func balanceOf(s *memory.Store, id string) int64 {
	for _, a := range s.Accounts() {
		if a.ID == id {
			return a.Balance
		}
	}
	return -1
}

// I1 (money conservation), I2 (solvency), I8 (outbox written with the postings).
func TestPostConservationSolvencyAndOutbox(t *testing.T) {
	s, svc := fixture()
	tx := ledger.Transaction{
		TenantID: "t1", TransactionID: "tx-1", IdempotencyKey: "idem-1", RoundID: "round-1",
		Entries: []ledger.Entry{
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -2500, Reason: ledger.ReasonRoundStake},
			{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 2500, Reason: ledger.ReasonRoundStake},
		},
	}
	res, err := svc.Post(context.Background(), tx)
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if !res.Committed || res.Replayed || len(res.PostingIDs) != 2 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if got := balanceOf(s, "t1:p1:REAL:EUR"); got != 7500 {
		t.Fatalf("p1 balance = %d, want 7500", got)
	}
	if got := balanceOf(s, "t1:HOUSE:REAL:EUR"); got != 502500 {
		t.Fatalf("house balance = %d, want 502500", got)
	}
	if err := ledger.CheckConservation(s.Postings()); err != nil {
		t.Fatalf("I1 violated: %v", err)
	}
	if err := ledger.CheckSolvency(s.Accounts()); err != nil {
		t.Fatalf("I2 violated: %v", err)
	}
	if err := ledger.CheckPostingRules(s.Postings()); err != nil {
		t.Fatalf("posting rules violated: %v", err)
	}
	evs := s.Events()
	if len(evs) != 1 || evs[0].EventType != "ledger.transaction_posted" || evs[0].TenantID != "t1" {
		t.Fatalf("I8 violated: %+v", evs)
	}
	if err := evs[0].Validate(); err != nil {
		t.Fatalf("invalid outbox event: %v", err)
	}
}

func TestValidateTransactionRejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name string
		tx   ledger.Transaction
	}{
		{"single entry", ledger.Transaction{TenantID: "t1", TransactionID: "x", IdempotencyKey: "k",
			Entries: []ledger.Entry{{AccountID: "a", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 1, Reason: ledger.ReasonRoundStake}}}},
		{"unbalanced", ledger.Transaction{TenantID: "t1", TransactionID: "x", IdempotencyKey: "k",
			Entries: []ledger.Entry{
				{AccountID: "a", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -100, Reason: ledger.ReasonRoundStake},
				{AccountID: "b", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 90, Reason: ledger.ReasonRoundStake},
			}}},
		{"mixed currencies", ledger.Transaction{TenantID: "t1", TransactionID: "x", IdempotencyKey: "k",
			Entries: []ledger.Entry{
				{AccountID: "a", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -100, Reason: ledger.ReasonRoundStake},
				{AccountID: "b", Wallet: ledger.WalletReal, Currency: "USDC", Amount: 100, Reason: ledger.ReasonRoundStake},
			}}},
		{"zero amount", ledger.Transaction{TenantID: "t1", TransactionID: "x", IdempotencyKey: "k",
			Entries: []ledger.Entry{
				{AccountID: "a", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 0, Reason: ledger.ReasonRoundStake},
				{AccountID: "b", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 0, Reason: ledger.ReasonRoundStake},
			}}},
		{"bonus cash-out", ledger.Transaction{TenantID: "t1", TransactionID: "x", IdempotencyKey: "k",
			Entries: []ledger.Entry{
				{AccountID: "t1:p1:BONUS:EUR", Wallet: ledger.WalletBonus, Currency: "EUR", Amount: -100, Reason: ledger.ReasonWithdrawal},
				{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 100, Reason: ledger.ReasonWithdrawal},
			}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ledger.ValidateTransaction(tc.tx)
			if err == nil {
				t.Fatal("expected validation error")
			}
			if tc.name == "bonus cash-out" && !errors.Is(err, ledger.ErrBonusCashOut) {
				t.Fatalf("expected ErrBonusCashOut, got %v", err)
			}
		})
	}
}

// I2 (solvency): a failing transaction leaves no partial state behind.
func TestPostInsufficientFundsRollsBackAtomically(t *testing.T) {
	s, svc := fixture()
	_, err := svc.Post(context.Background(), ledger.Transaction{
		TenantID: "t1", TransactionID: "tx-fail", IdempotencyKey: "idem-fail",
		Entries: []ledger.Entry{
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -20000, Reason: ledger.ReasonRoundStake},
			{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 20000, Reason: ledger.ReasonRoundStake},
		},
	})
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
	if got := balanceOf(s, "t1:p1:REAL:EUR"); got != 10000 {
		t.Fatalf("balance changed on rollback: %d", got)
	}
	if len(s.Postings()) != 0 || len(s.Events()) != 0 {
		t.Fatal("partial postings or outbox event survived rollback")
	}
}

// I3 (idempotent settlement): same key + same request replays; different request conflicts;
// keys are tenant-scoped.
func TestPostIdempotency(t *testing.T) {
	s, svc := fixture()
	ctx := context.Background()
	tx := ledger.Transaction{
		TenantID: "t1", TransactionID: "tx-1", IdempotencyKey: "k-1", RoundID: "r-1",
		Entries: []ledger.Entry{
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -100, Reason: ledger.ReasonBoosterCost},
			{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 100, Reason: ledger.ReasonBoosterCost},
		},
	}
	if _, err := svc.Post(ctx, tx); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Post(ctx, tx)
	if err != nil || !res.Replayed || res.Committed {
		t.Fatalf("replay = %+v, %v", res, err)
	}
	if len(s.Postings()) != 2 || len(s.Events()) != 1 {
		t.Fatal("replay duplicated postings or events")
	}
	conflict := tx
	conflict.Entries = append([]ledger.Entry(nil), tx.Entries...)
	conflict.Entries[0].Amount = -200
	conflict.Entries[1].Amount = 200
	if _, err := svc.Post(ctx, conflict); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
	// The same key under a different tenant must not collide.
	otherTenant := tx
	otherTenant.TenantID = "t2"
	otherTenant.Entries = []ledger.Entry{
		{AccountID: "t2:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -100, Reason: ledger.ReasonBoosterCost},
		{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 100, Reason: ledger.ReasonBoosterCost},
	}
	otherTenant.Entries[1].AccountID = "t2:p1:REAL:EUR"
	otherTenant.Entries[1].Amount = 100 // self-transfer is legal but net zero
	if _, err := svc.Post(ctx, otherTenant); err != nil {
		t.Fatalf("tenant-scoped idempotency key rejected: %v", err)
	}
}

// I3 under concurrent duplicate provider callbacks.
func TestPostConcurrentDuplicateDelivery(t *testing.T) {
	s, svc := fixture()
	tx := ledger.Transaction{
		TenantID: "t1", TransactionID: "tx-dup", IdempotencyKey: "k-dup", RoundID: "r-dup",
		Entries: []ledger.Entry{
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -300, Reason: ledger.ReasonRoundStake},
			{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 300, Reason: ledger.ReasonRoundStake},
		},
	}
	const n = 32
	var committed, replayed, conflicted atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tCopy := tx
			tCopy.IdempotencyKey = fmt.Sprintf("k-dup-%d", i%2) // two keys racing on the same transaction ID
			res, err := svc.Post(context.Background(), tCopy)
			if errors.Is(err, ledger.ErrIdempotencyConflict) {
				conflicted.Add(1)
				return
			}
			if err != nil {
				errs <- err
				return
			}
			if res.Committed {
				committed.Add(1)
			}
			if res.Replayed {
				replayed.Add(1)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Post: %v", err)
	}
	if committed.Load() != 1 || committed.Load()+replayed.Load()+conflicted.Load() != n {
		t.Fatalf("committed=%d replayed=%d conflicted=%d, want 1 committed and total %d",
			committed.Load(), replayed.Load(), conflicted.Load(), n)
	}
	if got := balanceOf(s, "t1:p1:REAL:EUR"); got != 9700 {
		t.Fatalf("p1 balance = %d, want 9700 (debit applied once)", got)
	}
	if err := ledger.CheckConservation(s.Postings()); err != nil {
		t.Fatalf("I1 violated under concurrency: %v", err)
	}
	if err := ledger.CheckSolvency(s.Accounts()); err != nil {
		t.Fatalf("I2 violated under concurrency: %v", err)
	}
}

// I6 (tenant isolation): cross-tenant account reference is rejected.
func TestPostCrossTenantAccountRejected(t *testing.T) {
	_, svc := fixture()
	_, err := svc.Post(context.Background(), ledger.Transaction{
		TenantID: "t2", TransactionID: "tx-x", IdempotencyKey: "k-x",
		Entries: []ledger.Entry{
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -100, Reason: ledger.ReasonRoundStake},
			{AccountID: "t2:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 100, Reason: ledger.ReasonRoundStake},
		},
	})
	if !errors.Is(err, ledger.ErrAccountNotFound) {
		t.Fatalf("expected ErrAccountNotFound, got %v", err)
	}
}

// Multiple entries against the same account in one round (stake debit + payout credit).
func TestPostMultipleEntriesForSameAccount(t *testing.T) {
	s, svc := fixture()
	_, err := svc.Post(context.Background(), ledger.Transaction{
		TenantID: "t1", TransactionID: "tx-round", IdempotencyKey: "k-round", RoundID: "round-9",
		Entries: []ledger.Entry{
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -1000, Reason: ledger.ReasonRoundStake},
			{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 1000, Reason: ledger.ReasonRoundStake},
			{AccountID: "t1:HOUSE:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: -1500, Reason: ledger.ReasonRoundPayout},
			{AccountID: "t1:p1:REAL:EUR", Wallet: ledger.WalletReal, Currency: "EUR", Amount: 1500, Reason: ledger.ReasonRoundPayout},
		},
	})
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if got := balanceOf(s, "t1:p1:REAL:EUR"); got != 10500 {
		t.Fatalf("p1 balance = %d, want 10500", got)
	}
	if got := balanceOf(s, "t1:HOUSE:REAL:EUR"); got != 499500 {
		t.Fatalf("house balance = %d, want 499500", got)
	}
	if err := ledger.CheckConservation(s.Postings()); err != nil {
		t.Fatalf("I1 violated: %v", err)
	}
}

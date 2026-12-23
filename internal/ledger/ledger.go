// Package ledger implements the double-entry core shared by every money
// movement in web3_boosters. It enforces invariants I1, I2 and I8 and is
// storage-agnostic so the same tests run against the in-memory and PostgreSQL stores.
package ledger

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ysofologis/web3_boosters/internal/money"
)

var (
	ErrUnbalanced          = errors.New("transaction is unbalanced")
	ErrInvalidTransaction  = errors.New("invalid transaction")
	ErrInsufficientFunds   = errors.New("insufficient funds")
	ErrBonusCashOut        = errors.New("bonus wallet cannot be cashed out")
	ErrAccountNotFound     = errors.New("account not found")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different request")
	ErrVersionConflict     = errors.New("account version conflict")
)

// WalletClass separates withdrawable REAL funds from BONUS funds.
type WalletClass string

const (
	WalletReal  WalletClass = "REAL"
	WalletBonus WalletClass = "BONUS"
)

// Valid reports whether the wallet class is REAL or BONUS.
func (w WalletClass) Valid() bool { return w == WalletReal || w == WalletBonus }

// EntryReason classifies a posting for accounting and cash-out rules.
type EntryReason string

const (
	ReasonRoundStake    EntryReason = "ROUND_STAKE"
	ReasonRoundPayout   EntryReason = "ROUND_PAYOUT"
	ReasonBoosterCost   EntryReason = "BOOSTER_COST"
	ReasonBoosterPayout EntryReason = "BOOSTER_PAYOUT"
	ReasonBonusExpire   EntryReason = "BONUS_EXPIRE"
	ReasonWithdrawal    EntryReason = "WITHDRAWAL"
)

// Valid reports whether the reason is one of the six ledger reasons.
func (r EntryReason) Valid() bool {
	switch r {
	case ReasonRoundStake, ReasonRoundPayout, ReasonBoosterCost,
		ReasonBoosterPayout, ReasonBonusExpire, ReasonWithdrawal:
		return true
	default:
		return false
	}
}

// Account is a tenant-scoped real-money or bonus balance for one currency.
type Account struct {
	ID        string
	TenantID  string
	OwnerID   string
	Wallet    WalletClass
	Currency  string
	Balance   int64
	Version   int64
	UpdatedAt time.Time
}

// Entry is a signed amount in minor units: positive = credit, negative = debit.
type Entry struct {
	AccountID string
	Wallet    WalletClass
	Currency  string
	Amount    int64
	Reason    EntryReason
}

// Posting is the immutable accounting record of one account's side of a transaction.
type Posting struct {
	ID             string
	TenantID       string
	TransactionID  string
	AccountID      string
	Wallet         WalletClass
	Currency       string
	Amount         int64
	Reason         EntryReason
	IdempotencyKey string
	RoundID        string
	CreatedAt      time.Time
}

// Transaction is the input to Service.Post. RequestHash binds the exact
// entries to the idempotency key (invariant I3).
// Transaction is a balanced set of entries with an idempotency key and business transaction ID.
type Transaction struct {
	TenantID       string
	TransactionID  string
	IdempotencyKey string
	RoundID        string
	Entries        []Entry
}

// IdempotencyRecord proves a key was already committed in this tenant.
type IdempotencyRecord struct {
	TenantID      string
	Key           string
	TransactionID string
	RequestHash   string
	CreatedAt     time.Time
}

// Result describes the outcome of Service.Post.
type Result struct {
	TransactionID string
	Committed     bool
	Replayed      bool
	PostingIDs    []string
}

// ValidateTransaction enforces identifiers, single currency, non-zero entries, withdrawal rules and balance.
func ValidateTransaction(tx Transaction) error {
	if tx.TenantID == "" || tx.TransactionID == "" || tx.IdempotencyKey == "" {
		return fmt.Errorf("%w: tenant, transaction and idempotency identifiers are required", ErrInvalidTransaction)
	}
	if len(tx.Entries) < 2 {
		return fmt.Errorf("%w: at least two entries are required", ErrInvalidTransaction)
	}
	total := new(big.Int)
	currency := ""
	for i, e := range tx.Entries {
		if e.AccountID == "" || !e.Wallet.Valid() || !e.Reason.Valid() || e.Amount == 0 {
			return fmt.Errorf("%w: entry %d is invalid", ErrInvalidTransaction, i)
		}
		if _, err := money.New(e.Amount, e.Currency); err != nil {
			return fmt.Errorf("%w: entry %d: %v", ErrInvalidTransaction, i, err)
		}
		if currency == "" {
			currency = e.Currency
		} else if currency != e.Currency {
			return fmt.Errorf("%w: mixed currencies in one transaction", ErrInvalidTransaction)
		}
		if e.Reason == ReasonWithdrawal && e.Wallet != WalletReal {
			return fmt.Errorf("%w: %w", ErrInvalidTransaction, ErrBonusCashOut)
		}
		total.Add(total, big.NewInt(e.Amount))
	}
	if total.Sign() != 0 {
		return fmt.Errorf("%w: net %s", ErrUnbalanced, total.String())
	}
	return nil
}

// CheckConservation verifies invariant I1 for a snapshot of postings, per tenant and currency.
func CheckConservation(postings []Posting) error {
	totals := make(map[string]*big.Int)
	for _, p := range postings {
		k := p.TenantID + "\x00" + p.Currency
		if totals[k] == nil {
			totals[k] = new(big.Int)
		}
		totals[k].Add(totals[k], big.NewInt(p.Amount))
	}
	for k, v := range totals {
		if v.Sign() != 0 {
			return fmt.Errorf("%w: bucket %q net %s", ErrUnbalanced, k, v.String())
		}
	}
	return nil
}

// CheckSolvency verifies invariant I2: no account has a negative balance.
func CheckSolvency(accounts []Account) error {
	for _, a := range accounts {
		if a.Balance < 0 {
			return fmt.Errorf("%w: account %s balance %d", ErrInsufficientFunds, a.ID, a.Balance)
		}
	}
	return nil
}

// CheckPostingRules verifies no zero amounts and that only REAL wallets cash out.
func CheckPostingRules(postings []Posting) error {
	for i, p := range postings {
		if p.Amount == 0 || !p.Wallet.Valid() || !p.Reason.Valid() {
			return fmt.Errorf("%w: posting %d invalid", ErrInvalidTransaction, i)
		}
		if p.Reason == ReasonWithdrawal && p.Wallet != WalletReal {
			return fmt.Errorf("%w: posting %d", ErrBonusCashOut, i)
		}
	}
	return nil
}

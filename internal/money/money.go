// Package money implements fixed-point minor-unit arithmetic.
// Floating point is forbidden in settlement paths: a single rounding error
// breaks balance conservation (invariant I1).
package money

import (
	"errors"
	"fmt"
	"math/big"
	"regexp"
)

var (
	ErrCurrency = errors.New("invalid currency")
	ErrOverflow = errors.New("money overflow")
)

var currencyPattern = regexp.MustCompile(`^[A-Z0-9]{3,16}$`)

// Money represents an amount in minor units of an ISO-like currency or token
// symbol (e.g. cents for EUR, smallest unit for USDC). Amount may be negative
// for signed postings; account balances must never be negative.
// Money is an integer minor-unit amount in one currency; checked big.Int arithmetic prevents silent overflow.
type Money struct {
	Minor    int64
	Currency string
}

// New constructs a Money after validating its currency symbol.
func New(minor int64, currency string) (Money, error) {
	m := Money{Minor: minor, Currency: currency}
	if err := m.Validate(); err != nil {
		return Money{}, err
	}
	return m, nil
}

// MustNew constructs a Money and panics on an invalid currency (test/fixture helper).
func MustNew(minor int64, currency string) Money {
	m, err := New(minor, currency)
	if err != nil {
		panic(err)
	}
	return m
}

// Validate checks the currency symbol pattern.
func (m Money) Validate() error {
	if !currencyPattern.MatchString(m.Currency) {
		return fmt.Errorf("%w: %q", ErrCurrency, m.Currency)
	}
	return nil
}

// IsZero reports whether the minor-unit amount is zero.
func (m Money) IsZero() bool { return m.Minor == 0 }

// Sign returns -1, 0 or 1 for the amount.
func (m Money) Sign() int {
	switch {
	case m.Minor < 0:
		return -1
	case m.Minor > 0:
		return 1
	default:
		return 0
	}
}

// String renders the currency and minor-unit amount.
func (m Money) String() string { return fmt.Sprintf("%s %d", m.Currency, m.Minor) }

// SameCurrency rejects mixing two different currencies.
func SameCurrency(a, b Money) error {
	if a.Currency != b.Currency {
		return fmt.Errorf("%w: %s vs %s", ErrCurrency, a.Currency, b.Currency)
	}
	return nil
}

// Add returns a checked sum of two same-currency amounts.
func Add(a, b Money) (Money, error) {
	if err := SameCurrency(a, b); err != nil {
		return Money{}, err
	}
	return checked(big.NewInt(a.Minor).Add(big.NewInt(a.Minor), big.NewInt(b.Minor)), a.Currency)
}

// Sub returns a checked difference of two same-currency amounts.
func Sub(a, b Money) (Money, error) {
	if err := SameCurrency(a, b); err != nil {
		return Money{}, err
	}
	return checked(big.NewInt(a.Minor).Sub(big.NewInt(a.Minor), big.NewInt(b.Minor)), a.Currency)
}

// Mul returns a checked product of a Money and an integer factor.
func Mul(a Money, factor int64) (Money, error) {
	return checked(new(big.Int).Mul(big.NewInt(a.Minor), big.NewInt(factor)), a.Currency)
}

// Neg returns a checked arithmetic negation.
func Neg(a Money) (Money, error) {
	return checked(new(big.Int).Neg(big.NewInt(a.Minor)), a.Currency)
}

func checked(v *big.Int, currency string) (Money, error) {
	if !v.IsInt64() {
		return Money{}, ErrOverflow
	}
	return Money{Minor: v.Int64(), Currency: currency}, nil
}

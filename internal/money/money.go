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
type Money struct {
	Minor    int64
	Currency string
}

func New(minor int64, currency string) (Money, error) {
	m := Money{Minor: minor, Currency: currency}
	if err := m.Validate(); err != nil {
		return Money{}, err
	}
	return m, nil
}

func MustNew(minor int64, currency string) Money {
	m, err := New(minor, currency)
	if err != nil {
		panic(err)
	}
	return m
}

func (m Money) Validate() error {
	if !currencyPattern.MatchString(m.Currency) {
		return fmt.Errorf("%w: %q", ErrCurrency, m.Currency)
	}
	return nil
}

func (m Money) IsZero() bool { return m.Minor == 0 }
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

func (m Money) String() string { return fmt.Sprintf("%s %d", m.Currency, m.Minor) }

func SameCurrency(a, b Money) error {
	if a.Currency != b.Currency {
		return fmt.Errorf("%w: %s vs %s", ErrCurrency, a.Currency, b.Currency)
	}
	return nil
}

func Add(a, b Money) (Money, error) {
	if err := SameCurrency(a, b); err != nil {
		return Money{}, err
	}
	return checked(big.NewInt(a.Minor).Add(big.NewInt(a.Minor), big.NewInt(b.Minor)), a.Currency)
}

func Sub(a, b Money) (Money, error) {
	if err := SameCurrency(a, b); err != nil {
		return Money{}, err
	}
	return checked(big.NewInt(a.Minor).Sub(big.NewInt(a.Minor), big.NewInt(b.Minor)), a.Currency)
}

func Mul(a Money, factor int64) (Money, error) {
	return checked(new(big.Int).Mul(big.NewInt(a.Minor), big.NewInt(factor)), a.Currency)
}

func Neg(a Money) (Money, error) {
	return checked(new(big.Int).Neg(big.NewInt(a.Minor)), a.Currency)
}

func checked(v *big.Int, currency string) (Money, error) {
	if !v.IsInt64() {
		return Money{}, ErrOverflow
	}
	return Money{Minor: v.Int64(), Currency: currency}, nil
}

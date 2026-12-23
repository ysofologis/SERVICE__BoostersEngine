package money

import (
	"errors"
	"math"
	"testing"
)

func TestArithmetic(t *testing.T) {
	a := MustNew(250, "EUR")
	b := MustNew(-100, "EUR")

	sum, err := Add(a, b)
	if err != nil || sum.Minor != 150 || sum.Currency != "EUR" {
		t.Fatalf("Add = %v, %v", sum, err)
	}
	diff, err := Sub(a, b)
	if err != nil || diff.Minor != 350 {
		t.Fatalf("Sub = %v, %v", diff, err)
	}
	prod, err := Mul(a, 3)
	if err != nil || prod.Minor != 750 {
		t.Fatalf("Mul = %v, %v", prod, err)
	}
	neg, err := Neg(b)
	if err != nil || neg.Minor != 100 {
		t.Fatalf("Neg = %v, %v", neg, err)
	}
	if !MustNew(0, "USDC").IsZero() || MustNew(-1, "EUR").Sign() != -1 || MustNew(1, "EUR").Sign() != 1 {
		t.Fatal("zero/sign predicates failed")
	}
}

func TestOverflowIsRejected(t *testing.T) {
	max := MustNew(math.MaxInt64, "EUR")
	one := MustNew(1, "EUR")
	if _, err := Add(max, one); !errors.Is(err, ErrOverflow) {
		t.Fatalf("Add overflow: got %v", err)
	}
	if _, err := Mul(max, 2); !errors.Is(err, ErrOverflow) {
		t.Fatalf("Mul overflow: got %v", err)
	}
	min := MustNew(math.MinInt64, "EUR")
	if _, err := Neg(min); !errors.Is(err, ErrOverflow) {
		t.Fatalf("Neg(MinInt64) overflow: got %v", err)
	}
}

func TestCurrencyValidation(t *testing.T) {
	if _, err := New(10, "eur"); !errors.Is(err, ErrCurrency) {
		t.Fatalf("lowercase currency accepted: %v", err)
	}
	if _, err := New(10, "EU"); !errors.Is(err, ErrCurrency) {
		t.Fatalf("short currency accepted: %v", err)
	}
	if _, err := New(10, "USDC123456789012345"); !errors.Is(err, ErrCurrency) {
		t.Fatalf("long currency accepted: %v", err)
	}
	if _, err := New(10, "USDC"); err != nil {
		t.Fatalf("USDC rejected: %v", err)
	}
	if _, err := Add(MustNew(1, "EUR"), MustNew(1, "USDC")); !errors.Is(err, ErrCurrency) {
		t.Fatalf("mixed currency accepted: %v", err)
	}
}

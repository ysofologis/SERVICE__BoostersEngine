// Package eval implements the pure, deterministic booster evaluator
// (invariants I4 and I5). It performs no I/O, uses no clock other than the
// round timestamp passed in, and never mutates its inputs.
package eval

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/money"
)

var ErrInvalidRound = errors.New("invalid round")

// SkipReason is a machine-readable reason why a grant was not applied to a round.
type SkipReason string

const (
	SkipNotActive         SkipReason = "NOT_ACTIVE"
	SkipExpired           SkipReason = "EXPIRED"
	SkipNoRoundsLeft      SkipReason = "NO_ROUNDS_LEFT"
	SkipCapReached        SkipReason = "CAP_REACHED"
	SkipIneligibleGame    SkipReason = "INELIGIBLE_GAME"
	SkipBelowMinBet       SkipReason = "BELOW_MIN_BET"
	SkipAboveMaxBet       SkipReason = "ABOVE_MAX_BET"
	SkipIneligibleVIP     SkipReason = "INELIGIBLE_VIP"
	SkipStackingConflict  SkipReason = "STACKING_CONFLICT"
	SkipRGLimit           SkipReason = "RG_LIMIT"
	SkipUnknownDefinition SkipReason = "UNKNOWN_DEFINITION"
)

// Round is the settled game outcome before booster adjustments.
type Round struct {
	TenantID    string
	GameID      string
	RoundID     string
	PlayerID    string
	VIPTier     int
	StakeMinor  int64
	PayoutMinor int64
	Wallet      ledger.WalletClass
	OccurredAt  time.Time
}

// RGContext carries deterministic responsible-gambling state as of the round.
// A non-positive remaining-limit value means "no limit configured" (zero-value idiom).
// RGContext carries deterministic responsible-gambling limits as of the round.
type RGContext struct {
	SelfExcluded          bool
	RemainingDepositLimit int64
	RemainingLossLimit    int64
}

// CatalogSnapshot binds a version hash to the definitions active for evaluation.
type CatalogSnapshot struct {
	Version     string
	Definitions map[string]domain.BoosterDefinition // keyed by definition ID
}

// AppliedBooster records one grant's integer credit and destination wallet.
type AppliedBooster struct {
	GrantID           string
	DefinitionID      string
	DefinitionVersion int
	AdjustmentMinor   int64
	Wallet            ledger.WalletClass
}

// SkippedGrant pairs a grant ID with its skip reason.
type SkippedGrant struct {
	GrantID string
	Reason  SkipReason
}

// DecisionTrace is the immutable, hash-identifiable result of evaluating a round.
type DecisionTrace struct {
	TenantID             string
	RoundID              string
	CatalogVersion       string
	Applied              []AppliedBooster
	Skipped              []SkippedGrant
	TotalAdjustmentMinor int64
	TraceHash            string
}

func (r Round) validate() error {
	if r.TenantID == "" || r.GameID == "" || r.RoundID == "" || r.PlayerID == "" {
		return ErrInvalidRound
	}
	if !r.Wallet.Valid() || r.StakeMinor <= 0 || r.PayoutMinor < 0 {
		return ErrInvalidRound
	}
	return nil
}

func (r Round) netLoss() int64 {
	if r.PayoutMinor >= r.StakeMinor {
		return 0
	}
	return r.StakeMinor - r.PayoutMinor
}

func (g RGContext) blocks(r Round) bool {
	if g.SelfExcluded {
		return true
	}
	if g.RemainingLossLimit > 0 && r.netLoss() > g.RemainingLossLimit {
		return true
	}
	if g.RemainingDepositLimit > 0 && r.StakeMinor > g.RemainingDepositLimit {
		return true
	}
	return false
}

// Evaluate is a pure, deterministic function from a round, locked grants and catalog to a DecisionTrace.
func Evaluate(r Round, grants []domain.BoosterGrant, catalog CatalogSnapshot, rg RGContext) (DecisionTrace, error) {
	if err := r.validate(); err != nil {
		return DecisionTrace{}, err
	}
	trace := DecisionTrace{
		TenantID:       r.TenantID,
		RoundID:        r.RoundID,
		CatalogVersion: catalog.Version,
		Applied:        make([]AppliedBooster, 0),
		Skipped:        make([]SkippedGrant, 0),
	}

	// Deterministic order independent of caller slice/map ordering.
	ordered := append([]domain.BoosterGrant(nil), grants...)
	sort.Slice(ordered, func(i, j int) bool {
		pi, pj := priority(ordered[i], catalog), priority(ordered[j], catalog)
		if pi != pj {
			return pi < pj
		}
		return ordered[i].ID < ordered[j].ID
	})

	usedGroups := make(map[string]bool)
	total := int64(0)
	for _, g := range ordered {
		if g.TenantID != r.TenantID || g.PlayerID != r.PlayerID {
			continue // never evaluate another tenant's or player's grant
		}
		if reason := grantSkipReason(g, r, rg); reason != "" {
			trace.Skipped = append(trace.Skipped, SkippedGrant{GrantID: g.ID, Reason: reason})
			continue
		}
		def, ok := catalog.Definitions[g.DefinitionID]
		if !ok || def.ID != g.DefinitionID {
			trace.Skipped = append(trace.Skipped, SkippedGrant{GrantID: g.ID, Reason: SkipUnknownDefinition})
			continue
		}
		if reason := eligibilitySkip(def, r); reason != "" {
			trace.Skipped = append(trace.Skipped, SkippedGrant{GrantID: g.ID, Reason: reason})
			continue
		}
		if def.StackingGroup != "" && usedGroups[def.StackingGroup] {
			trace.Skipped = append(trace.Skipped, SkippedGrant{GrantID: g.ID, Reason: SkipStackingConflict})
			continue
		}
		if def.Type == domain.TypePointsBoost {
			// Non-cash multiplier: recorded in the trace for analytics but
			// produces no ledger posting.
			trace.Applied = append(trace.Applied, AppliedBooster{
				GrantID: g.ID, DefinitionID: def.ID, DefinitionVersion: def.Version,
				AdjustmentMinor: 0, Wallet: ledger.WalletReal,
			})
			if def.StackingGroup != "" {
				usedGroups[def.StackingGroup] = true
			}
			continue
		}
		adj, err := adjustment(def, r)
		if err != nil {
			return DecisionTrace{}, fmt.Errorf("grant %s: %w", g.ID, err)
		}
		maxByGrant := g.CapMinor - g.SpentMinor
		if maxByGrant < adj {
			adj = maxByGrant
		}
		if adj <= 0 {
			trace.Skipped = append(trace.Skipped, SkippedGrant{GrantID: g.ID, Reason: SkipCapReached})
			continue
		}
		wallet := ledger.WalletReal
		if def.Type == domain.TypeWagerRebate {
			wallet = ledger.WalletBonus
		}
		sum, err := money.Add(money.MustNew(total, "EUR"), money.MustNew(adj, "EUR"))
		if err != nil {
			trace.Skipped = append(trace.Skipped, SkippedGrant{GrantID: g.ID, Reason: SkipCapReached})
			continue
		}
		total = sum.Minor
		trace.Applied = append(trace.Applied, AppliedBooster{
			GrantID:           g.ID,
			DefinitionID:      def.ID,
			DefinitionVersion: def.Version,
			AdjustmentMinor:   adj,
			Wallet:            wallet,
		})
		if def.StackingGroup != "" {
			usedGroups[def.StackingGroup] = true
		}
	}
	trace.TotalAdjustmentMinor = total
	hash, err := traceHash(trace)
	if err != nil {
		return DecisionTrace{}, err
	}
	trace.TraceHash = hash
	return trace, nil
}

func priority(g domain.BoosterGrant, c CatalogSnapshot) int {
	if def, ok := c.Definitions[g.DefinitionID]; ok {
		return def.Priority
	}
	return 1 << 30
}

func grantSkipReason(g domain.BoosterGrant, r Round, rg RGContext) SkipReason {
	if rg.blocks(r) {
		return SkipRGLimit
	}
	if g.State != domain.GrantActive {
		return SkipNotActive
	}
	if !r.OccurredAt.Before(g.ExpiresAt) {
		return SkipExpired
	}
	if g.RemainingRounds <= 0 {
		return SkipNoRoundsLeft
	}
	if g.SpentMinor >= g.CapMinor {
		return SkipCapReached
	}
	return ""
}

func eligibilitySkip(d domain.BoosterDefinition, r Round) SkipReason {
	e := d.Eligibility
	if e.MinBetMinor > 0 && r.StakeMinor < e.MinBetMinor {
		return SkipBelowMinBet
	}
	if e.MaxBetMinor > 0 && r.StakeMinor > e.MaxBetMinor {
		return SkipAboveMaxBet
	}
	if e.VIPMin > 0 && r.VIPTier < e.VIPMin {
		return SkipIneligibleVIP
	}
	if len(e.GameIDs) > 0 {
		found := false
		for _, id := range e.GameIDs {
			if id == r.GameID {
				found = true
				break
			}
		}
		if !found {
			return SkipIneligibleGame
		}
	}
	return ""
}

// adjustment computes the integer-minor-unit credit for one booster.
func adjustment(d domain.BoosterDefinition, r Round) (int64, error) {
	var raw int64
	switch d.Type {
	case domain.TypeWinMultiplier:
		if r.PayoutMinor <= 0 || d.Params.MultiplierBPS <= 10000 {
			return 0, nil
		}
		payout := money.MustNew(r.PayoutMinor, "EUR")
		extra, err := money.Mul(payout, d.Params.MultiplierBPS-10000)
		if err != nil {
			return 0, err
		}
		raw = extra.Minor / 10000 // deterministic floor division
		if d.Params.PayoutCapMinor > 0 {
			maxAdj := d.Params.PayoutCapMinor - r.PayoutMinor
			if maxAdj < 0 {
				maxAdj = 0
			}
			if raw > maxAdj {
				raw = maxAdj
			}
		}
	case domain.TypeCashback:
		if r.netLoss() <= 0 {
			return 0, nil
		}
		loss := money.MustNew(r.netLoss(), "EUR")
		adj, err := money.Mul(loss, d.Params.CashbackBPS)
		if err != nil {
			return 0, err
		}
		raw = adj.Minor / 10000
	case domain.TypeFreeSpins:
		adj, err := money.Mul(money.MustNew(d.Params.FreeSpinStakeMinor, "EUR"), d.Params.FreeSpinsCount)
		if err != nil {
			return 0, err
		}
		raw = adj.Minor
	case domain.TypePointsBoost:
		return 0, nil // non-cash multiplier; applied for analytics
	case domain.TypeWagerRebate:
		adj, err := money.Mul(money.MustNew(r.StakeMinor, "EUR"), d.Params.RebateBPS)
		if err != nil {
			return 0, err
		}
		raw = adj.Minor / 10000
	default:
		return 0, ErrInvalidRound
	}
	if d.Params.PayoutCapMinor > 0 && d.Type != domain.TypeWinMultiplier && raw > d.Params.PayoutCapMinor {
		raw = d.Params.PayoutCapMinor
	}
	return raw, nil
}

func traceHash(t DecisionTrace) (string, error) {
	canonical := struct {
		TenantID             string
		RoundID              string
		CatalogVersion       string
		Applied              []AppliedBooster
		Skipped              []SkippedGrant
		TotalAdjustmentMinor int64
	}{t.TenantID, t.RoundID, t.CatalogVersion, t.Applied, t.Skipped, t.TotalAdjustmentMinor}
	b, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("canonical trace: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

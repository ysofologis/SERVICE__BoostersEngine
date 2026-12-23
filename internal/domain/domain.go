// Package domain holds the Step 2 domain entities and state-machine rules.
// All monetary values are integer minor units; all ratios are integer basis
// points (10000 BPS = 1.0). No floats appear in any domain calculation.
package domain

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrInvalidDefinition  = errors.New("invalid booster definition")
	ErrInvalidCampaign    = errors.New("invalid campaign")
	ErrInvalidGrant       = errors.New("invalid booster grant")
	ErrIllegalTransition  = errors.New("illegal state transition")
	ErrNotEligible        = errors.New("player or round not eligible")
	ErrBudgetExhausted    = errors.New("campaign budget exhausted")
	ErrGrantExhausted     = errors.New("grant cap or rounds exhausted")
	ErrGrantExpired       = errors.New("grant expired")
	ErrActivationConflict = errors.New("activation key reused with different request")
)

// BoosterType enumerates the five supported promotional mechanics.
type BoosterType string

const (
	TypeWinMultiplier BoosterType = "WIN_MULTIPLIER"
	TypeCashback      BoosterType = "CASHBACK"
	TypeFreeSpins     BoosterType = "FREE_SPINS"
	TypePointsBoost   BoosterType = "POINTS_BOOST"
	TypeWagerRebate   BoosterType = "WAGER_REBATE"
)

// Valid reports whether the booster type is supported.
func (t BoosterType) Valid() bool {
	switch t {
	case TypeWinMultiplier, TypeCashback, TypeFreeSpins, TypePointsBoost, TypeWagerRebate:
		return true
	default:
		return false
	}
}

// DefinitionStatus tracks publication of a catalog version.
type DefinitionStatus string

const (
	DefinitionDraft     DefinitionStatus = "DRAFT"
	DefinitionPublished DefinitionStatus = "PUBLISHED"
	DefinitionRetired   DefinitionStatus = "RETIRED"
)

// BoosterParams holds integer parameters; unused fields are zero for a given type.
type BoosterParams struct {
	MultiplierBPS      int64 `json:"multiplier_bps,omitempty"`   // 30000 = 3x
	PayoutCapMinor     int64 `json:"payout_cap_minor,omitempty"` // 0 = uncapped
	CashbackBPS        int64 `json:"cashback_bps,omitempty"`     // 1000 = 10% of net loss
	FreeSpinsCount     int64 `json:"free_spins_count,omitempty"`
	FreeSpinStakeMinor int64 `json:"free_spin_stake_minor,omitempty"`
	RebateBPS          int64 `json:"rebate_bps,omitempty"` // 500 = 5% of stake
}

// Eligibility constrains which rounds a grant may apply to.
type Eligibility struct {
	MinBetMinor int64    `json:"min_bet_minor,omitempty"`
	MaxBetMinor int64    `json:"max_bet_minor,omitempty"` // 0 = no upper bound
	GameIDs     []string `json:"game_ids,omitempty"`      // empty = all games
	VIPMin      int      `json:"vip_min,omitempty"`       // 0 = all tiers
}

// BoosterDefinition is an immutable, versioned catalog entry.
type BoosterDefinition struct {
	ID            string           `json:"id"`
	TenantID      string           `json:"tenant_id"`
	Slug          string           `json:"slug"`
	Version       int              `json:"version"`
	Type          BoosterType      `json:"type"`
	Params        BoosterParams    `json:"params"`
	Eligibility   Eligibility      `json:"eligibility"`
	StackingGroup string           `json:"stacking_group,omitempty"` // empty = never conflicts
	Priority      int              `json:"priority"`
	CostMinor     int64            `json:"cost_minor"`
	Status        DefinitionStatus `json:"status"`
	CreatedAt     time.Time        `json:"created_at"`
}

// Validate checks identifiers, integer parameters and type-specific parameter rules.
func (d BoosterDefinition) Validate() error {
	if d.TenantID == "" || d.Slug == "" || d.Version < 1 || !d.Type.Valid() {
		return fmt.Errorf("%w: tenant, slug, version>=1 and type required", ErrInvalidDefinition)
	}
	if d.Params.MultiplierBPS < 0 || d.Params.PayoutCapMinor < 0 || d.Params.CashbackBPS < 0 ||
		d.Params.FreeSpinsCount < 0 || d.Params.FreeSpinStakeMinor < 0 || d.Params.RebateBPS < 0 {
		return fmt.Errorf("%w: negative parameter", ErrInvalidDefinition)
	}
	if d.Eligibility.MinBetMinor < 0 || d.Eligibility.MaxBetMinor < 0 || d.Eligibility.VIPMin < 0 ||
		(d.Eligibility.MaxBetMinor > 0 && d.Eligibility.MaxBetMinor < d.Eligibility.MinBetMinor) {
		return fmt.Errorf("%w: invalid eligibility", ErrInvalidDefinition)
	}
	if d.CostMinor < 0 {
		return fmt.Errorf("%w: negative cost", ErrInvalidDefinition)
	}
	switch d.Type {
	case TypeWinMultiplier:
		if d.Params.MultiplierBPS < 10000 {
			return fmt.Errorf("%w: WIN_MULTIPLIER requires multiplier >= 10000 BPS", ErrInvalidDefinition)
		}
	case TypeCashback:
		if d.Params.CashbackBPS <= 0 || d.Params.CashbackBPS > 10000 {
			return fmt.Errorf("%w: CASHBACK requires cashback in (0,10000] BPS", ErrInvalidDefinition)
		}
	case TypeFreeSpins:
		if d.Params.FreeSpinsCount <= 0 || d.Params.FreeSpinStakeMinor <= 0 {
			return fmt.Errorf("%w: FREE_SPINS requires count and stake > 0", ErrInvalidDefinition)
		}
	case TypeWagerRebate:
		if d.Params.RebateBPS <= 0 || d.Params.RebateBPS > 10000 {
			return fmt.Errorf("%w: WAGER_REBATE requires rebate in (0,10000] BPS", ErrInvalidDefinition)
		}
	case TypePointsBoost:
		if d.Params.MultiplierBPS < 10000 {
			return fmt.Errorf("%w: POINTS_BOOST requires multiplier >= 10000 BPS", ErrInvalidDefinition)
		}
	}
	return nil
}

// DeterministicID returns the globally unique primary key for a definition version.
func (d BoosterDefinition) DeterministicID() string {
	return fmt.Sprintf("%s:def:%s:v%d", d.TenantID, d.Slug, d.Version)
}

// Player is a tenant-scoped actor identified by an external player ID.
type Player struct {
	TenantID         string `json:"tenant_id"`
	ExternalPlayerID string `json:"external_player_id"`
	VIPTier          int    `json:"vip_tier"`
	Country          string `json:"country"`
}

// Targeting selects campaigns by VIP tier and country.
type Targeting struct {
	VIPMin    int      `json:"vip_min,omitempty"`
	VIPMax    int      `json:"vip_max,omitempty"` // 0 = any
	Countries []string `json:"countries,omitempty"`
	GameGroup string   `json:"game_group,omitempty"`
}

// Matches reports whether the player satisfies campaign targeting rules.
func (p Player) Matches(t Targeting) error {
	if p.VIPTier < t.VIPMin {
		return fmt.Errorf("%w: VIP tier below minimum", ErrNotEligible)
	}
	if t.VIPMax > 0 && p.VIPTier > t.VIPMax {
		return fmt.Errorf("%w: VIP tier above maximum", ErrNotEligible)
	}
	if len(t.Countries) > 0 {
		found := false
		for _, c := range t.Countries {
			if c == p.Country {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%w: country not targeted", ErrNotEligible)
		}
	}
	return nil
}

// CampaignStatus tracks the lifecycle of a budget-capped campaign.
type CampaignStatus string

const (
	CampaignDraft           CampaignStatus = "DRAFT"
	CampaignActive          CampaignStatus = "ACTIVE"
	CampaignCompleted       CampaignStatus = "COMPLETED"
	CampaignBudgetExhausted CampaignStatus = "BUDGET_EXHAUSTED"
	CampaignCanceled        CampaignStatus = "CANCELED"
)

// Campaign packages definitions, targeting, time window and a maximum minor-unit budget.
type Campaign struct {
	ID            string         `json:"id"`
	TenantID      string         `json:"tenant_id"`
	Name          string         `json:"name"`
	DefinitionIDs []string       `json:"definition_ids"`
	Targeting     Targeting      `json:"targeting"`
	BudgetMinor   int64          `json:"budget_minor"`
	SpentMinor    int64          `json:"spent_minor"`
	StartsAt      time.Time      `json:"starts_at"`
	EndsAt        time.Time      `json:"ends_at"`
	Status        CampaignStatus `json:"status"`
	Version       int64          `json:"version"`
	CreatedAt     time.Time      `json:"created_at"`
}

// Validate checks budget, time window and definition references.
func (c Campaign) Validate() error {
	if c.TenantID == "" || c.Name == "" || c.BudgetMinor <= 0 || c.SpentMinor < 0 ||
		c.SpentMinor > c.BudgetMinor || !c.EndsAt.After(c.StartsAt) || len(c.DefinitionIDs) == 0 {
		return fmt.Errorf("%w: invalid budget, window or definitions", ErrInvalidCampaign)
	}
	return nil
}

// Reserve atomically consumes budget on a row-locked campaign (invariant I7).
func (c *Campaign) Reserve(amount int64, now time.Time) error {
	if amount <= 0 {
		return fmt.Errorf("%w: non-positive amount", ErrInvalidCampaign)
	}
	if c.Status != CampaignActive && c.Status != CampaignBudgetExhausted {
		return fmt.Errorf("%w: status %s", ErrInvalidCampaign, c.Status)
	}
	if now.Before(c.StartsAt) || !now.Before(c.EndsAt) {
		return fmt.Errorf("%w: outside active window", ErrInvalidCampaign)
	}
	if c.Status == CampaignBudgetExhausted || c.SpentMinor+amount > c.BudgetMinor {
		c.Status = CampaignBudgetExhausted
		return ErrBudgetExhausted
	}
	c.SpentMinor += amount
	if c.SpentMinor == c.BudgetMinor {
		c.Status = CampaignBudgetExhausted
	}
	c.Version++
	return nil
}

// GrantState tracks the lifecycle of a player's booster grant.
type GrantState string

const (
	GrantPending   GrantState = "PENDING"
	GrantActive    GrantState = "ACTIVE"
	GrantExhausted GrantState = "EXHAUSTED"
	GrantExpired   GrantState = "EXPIRED"
	GrantCanceled  GrantState = "CANCELED"
	GrantRevoked   GrantState = "REVOKED"
)

// Valid reports whether the grant state is recognised.
func (s GrantState) Valid() bool {
	switch s {
	case GrantPending, GrantActive, GrantExhausted, GrantExpired, GrantCanceled, GrantRevoked:
		return true
	default:
		return false
	}
}

// CanTransitionGrant permits transitions from PENDING/ACTIVE only; terminal states are final.
func CanTransitionGrant(from, to GrantState) bool {
	if from == to {
		return false
	}
	switch from {
	case GrantPending:
		return to == GrantActive || to == GrantCanceled || to == GrantRevoked
	case GrantActive:
		return to == GrantExhausted || to == GrantExpired || to == GrantCanceled || to == GrantRevoked
	default:
		return false // terminal states are final
	}
}

// BoosterGrant is a player-owned instance of a definition version with caps and rounds.
type BoosterGrant struct {
	ID                string     `json:"id"`
	TenantID          string     `json:"tenant_id"`
	PlayerID          string     `json:"player_id"`
	DefinitionID      string     `json:"definition_id"`
	DefinitionVersion int        `json:"definition_version"`
	CampaignID        string     `json:"campaign_id"`
	ActivationKey     string     `json:"activation_key"`
	State             GrantState `json:"state"`
	RemainingRounds   int64      `json:"remaining_rounds"`
	CapMinor          int64      `json:"cap_minor"`
	SpentMinor        int64      `json:"spent_minor"`
	ExpiresAt         time.Time  `json:"expires_at"`
	RevokedReason     string     `json:"revoked_reason,omitempty"`
	Version           int64      `json:"version"`
	CreatedAt         time.Time  `json:"created_at"`
	ActivatedAt       time.Time  `json:"activated_at"`
}

// Validate checks identifiers, state and cap/round consistency.
func (g BoosterGrant) Validate() error {
	if g.ID == "" || g.TenantID == "" || g.PlayerID == "" || g.DefinitionID == "" ||
		g.CampaignID == "" || g.ActivationKey == "" || !g.State.Valid() {
		return fmt.Errorf("%w: missing identifiers or invalid state", ErrInvalidGrant)
	}
	if g.RemainingRounds < 0 || g.CapMinor < 0 || g.SpentMinor < 0 || g.SpentMinor > g.CapMinor {
		return fmt.Errorf("%w: invalid rounds or cap", ErrInvalidGrant)
	}
	return nil
}

// Transition applies a legal grant state change with an optional reason.
func (g *BoosterGrant) Transition(to GrantState, reason string) error {
	if !CanTransitionGrant(g.State, to) {
		return fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, g.State, to)
	}
	g.State = to
	g.RevokedReason = reason
	g.Version++
	return nil
}

// CheckUsable enforces invariant I4 at the moment of application.
func (g BoosterGrant) CheckUsable(now time.Time) error {
	if g.State != GrantActive {
		return fmt.Errorf("%w: state %s", ErrInvalidGrant, g.State)
	}
	if !now.Before(g.ExpiresAt) {
		return ErrGrantExpired
	}
	if g.RemainingRounds <= 0 || g.SpentMinor >= g.CapMinor {
		return ErrGrantExhausted
	}
	return nil
}

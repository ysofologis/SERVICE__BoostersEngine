package eval_test

import (
	"math/rand"
	"testing"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/ledger"
)

var now = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

func round(stake, payout int64) eval.Round {
	return eval.Round{
		TenantID: "t1", GameID: "slots-A", RoundID: "r1", PlayerID: "p1", VIPTier: 2,
		StakeMinor: stake, PayoutMinor: payout, Wallet: ledger.WalletReal, OccurredAt: now,
	}
}

func grant(id, defID string, cap, spent, rounds int64) domain.BoosterGrant {
	return domain.BoosterGrant{
		ID: id, TenantID: "t1", PlayerID: "p1", DefinitionID: defID,
		State: domain.GrantActive, RemainingRounds: rounds, CapMinor: cap, SpentMinor: spent,
		ExpiresAt: now.Add(time.Hour),
	}
}

func snapshot(version string, defs ...domain.BoosterDefinition) eval.CatalogSnapshot {
	m := make(map[string]domain.BoosterDefinition)
	for _, d := range defs {
		m[d.ID] = d
	}
	return eval.CatalogSnapshot{Version: version, Definitions: m}
}

func TestGoldenBoosterAdjustments(t *testing.T) {
	cases := []struct {
		name    string
		def     domain.BoosterDefinition
		round   eval.Round
		want    int64
		wantWlt ledger.WalletClass
	}{
		{
			name: "win multiplier clamped by payout cap",
			def: domain.BoosterDefinition{ID: "t1:def:triple:v1", TenantID: "t1", Slug: "triple", Version: 1,
				Type:   domain.TypeWinMultiplier,
				Params: domain.BoosterParams{MultiplierBPS: 30000, PayoutCapMinor: 5000}},
			round: round(1000, 2000), want: 3000, wantWlt: ledger.WalletReal,
		},
		{
			name: "cashback on net loss",
			def: domain.BoosterDefinition{ID: "t1:def:cb:v1", TenantID: "t1", Slug: "cb", Version: 1,
				Type: domain.TypeCashback, Params: domain.BoosterParams{CashbackBPS: 1000}},
			round: round(1000, 400), want: 60, wantWlt: ledger.WalletReal,
		},
		{
			name: "free spins upfront credit",
			def: domain.BoosterDefinition{ID: "t1:def:fs:v1", TenantID: "t1", Slug: "fs", Version: 1,
				Type:   domain.TypeFreeSpins,
				Params: domain.BoosterParams{FreeSpinsCount: 3, FreeSpinStakeMinor: 100}},
			round: round(1000, 0), want: 300, wantWlt: ledger.WalletReal,
		},
		{
			name: "wager rebate to bonus wallet",
			def: domain.BoosterDefinition{ID: "t1:def:reb:v1", TenantID: "t1", Slug: "reb", Version: 1,
				Type: domain.TypeWagerRebate, Params: domain.BoosterParams{RebateBPS: 500}},
			round: round(1000, 2000), want: 50, wantWlt: ledger.WalletBonus,
		},
		{
			name: "points boost is non-cash",
			def: domain.BoosterDefinition{ID: "t1:def:pts:v1", TenantID: "t1", Slug: "pts", Version: 1,
				Type: domain.TypePointsBoost, Params: domain.BoosterParams{MultiplierBPS: 20000}},
			round: round(1000, 2000), want: 0, wantWlt: ledger.WalletReal,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr, err := eval.Evaluate(tc.round,
				[]domain.BoosterGrant{grant("g1", tc.def.ID, 100000, 0, 5)},
				snapshot("v1", tc.def), eval.RGContext{})
			if err != nil {
				t.Fatal(err)
			}
			if tr.TotalAdjustmentMinor != tc.want {
				t.Fatalf("adjustment = %d, want %d (trace=%+v)", tr.TotalAdjustmentMinor, tc.want, tr)
			}
			if len(tr.Applied) != 1 || tr.Applied[0].Wallet != tc.wantWlt || tr.Applied[0].AdjustmentMinor != tc.want {
				t.Fatalf("applied = %+v", tr.Applied)
			}
			if len(tr.TraceHash) != 64 {
				t.Fatalf("trace hash = %q", tr.TraceHash)
			}
		})
	}
}

func TestStackingPriorityAndConflict(t *testing.T) {
	d1 := domain.BoosterDefinition{ID: "t1:def:a:v1", TenantID: "t1", Slug: "a", Version: 1,
		Type: domain.TypeCashback, Params: domain.BoosterParams{CashbackBPS: 1000},
		StackingGroup: "cashback", Priority: 1}
	d2 := domain.BoosterDefinition{ID: "t1:def:b:v1", TenantID: "t1", Slug: "b", Version: 1,
		Type: domain.TypeCashback, Params: domain.BoosterParams{CashbackBPS: 2000},
		StackingGroup: "cashback", Priority: 2}
	d3 := domain.BoosterDefinition{ID: "t1:def:c:v1", TenantID: "t1", Slug: "c", Version: 1,
		Type: domain.TypeWagerRebate, Params: domain.BoosterParams{RebateBPS: 500}, Priority: 3}
	grants := []domain.BoosterGrant{
		grant("g3", d3.ID, 100000, 0, 5),
		grant("g2", d2.ID, 100000, 0, 5),
		grant("g1", d1.ID, 100000, 0, 5),
	}
	tr, err := eval.Evaluate(round(1000, 400), grants, snapshot("v1", d1, d2, d3), eval.RGContext{})
	if err != nil {
		t.Fatal(err)
	}
	// netLoss=600 -> 10% = 60 from g1; g2 conflicts; g3 = 5% of stake = 50.
	if tr.TotalAdjustmentMinor != 110 || len(tr.Applied) != 2 {
		t.Fatalf("trace = %+v", tr)
	}
	if tr.Applied[0].GrantID != "g1" || tr.Applied[1].GrantID != "g3" {
		t.Fatalf("priority order = %+v", tr.Applied)
	}
	if len(tr.Skipped) != 1 || tr.Skipped[0].Reason != eval.SkipStackingConflict || tr.Skipped[0].GrantID != "g2" {
		t.Fatalf("skipped = %+v", tr.Skipped)
	}
}

func TestRGContextBlocksAllBoosters(t *testing.T) {
	d := domain.BoosterDefinition{ID: "t1:def:cb:v1", TenantID: "t1", Slug: "cb", Version: 1,
		Type: domain.TypeCashback, Params: domain.BoosterParams{CashbackBPS: 1000}}
	for _, rg := range []eval.RGContext{
		{SelfExcluded: true},
		{RemainingLossLimit: 100},
		{RemainingDepositLimit: 500},
	} {
		tr, err := eval.Evaluate(round(1000, 400),
			[]domain.BoosterGrant{grant("g1", d.ID, 10000, 0, 5)},
			snapshot("v1", d), rg)
		if err != nil || tr.TotalAdjustmentMinor != 0 || len(tr.Applied) != 0 ||
			len(tr.Skipped) != 1 || tr.Skipped[0].Reason != eval.SkipRGLimit {
			t.Fatalf("rg=%+v trace=%+v err=%v", rg, tr, err)
		}
	}
}

func TestSkipReasonsAndGrantCap(t *testing.T) {
	d := domain.BoosterDefinition{ID: "t1:def:cb:v1", TenantID: "t1", Slug: "cb", Version: 1,
		Type: domain.TypeCashback, Params: domain.BoosterParams{CashbackBPS: 1000, PayoutCapMinor: 30},
		Eligibility: domain.Eligibility{MinBetMinor: 500, MaxBetMinor: 2000,
			GameIDs: []string{"slots-A"}, VIPMin: 2}}
	capGrant := grant("g-cap", d.ID, 20, 0, 5)
	tr, err := eval.Evaluate(round(1000, 400), []domain.BoosterGrant{capGrant}, snapshot("v1", d), eval.RGContext{})
	if err != nil || tr.TotalAdjustmentMinor != 20 {
		t.Fatalf("grant cap clamp: %+v %v", tr, err)
	}
	expired := grant("g-exp", d.ID, 1000, 0, 5)
	expired.ExpiresAt = now
	noRounds := grant("g-rnd", d.ID, 1000, 0, 0)
	spent := grant("g-spt", d.ID, 1000, 1000, 5)
	inactive := grant("g-ina", d.ID, 1000, 0, 5)
	inactive.State = domain.GrantRevoked
	otherPlayer := grant("g-oth", d.ID, 1000, 0, 5)
	otherPlayer.PlayerID = "p2"
	tr, err = eval.Evaluate(round(100, 40),
		[]domain.BoosterGrant{expired, noRounds, spent, inactive, otherPlayer},
		snapshot("v1", d), eval.RGContext{})
	if err != nil {
		t.Fatal(err)
	}
	reasons := make(map[string]eval.SkipReason)
	for _, s := range tr.Skipped {
		reasons[s.GrantID] = s.Reason
	}
	if reasons["g-exp"] != eval.SkipExpired || reasons["g-rnd"] != eval.SkipNoRoundsLeft ||
		reasons["g-spt"] != eval.SkipCapReached || reasons["g-ina"] != eval.SkipNotActive {
		t.Fatalf("reasons = %+v", reasons)
	}
	if _, ok := reasons["g-oth"]; ok {
		t.Fatal("other player's grant was evaluated")
	}
	if _, ok := reasons["g-cap"]; ok {
		t.Fatal("unrelated grant appeared in trace")
	}
}

// Invariant I5: evaluation is a pure function of its inputs.
func TestDeterministicAcrossShuffles(t *testing.T) {
	d1 := domain.BoosterDefinition{ID: "t1:def:a:v1", TenantID: "t1", Slug: "a", Version: 1,
		Type: domain.TypeCashback, Params: domain.BoosterParams{CashbackBPS: 1000}, Priority: 1}
	d2 := domain.BoosterDefinition{ID: "t1:def:b:v1", TenantID: "t1", Slug: "b", Version: 1,
		Type: domain.TypeWagerRebate, Params: domain.BoosterParams{RebateBPS: 500}, Priority: 2}
	d3 := domain.BoosterDefinition{ID: "t1:def:c:v1", TenantID: "t1", Slug: "c", Version: 1,
		Type: domain.TypeFreeSpins, Params: domain.BoosterParams{FreeSpinsCount: 2, FreeSpinStakeMinor: 100}, Priority: 3}
	grants := []domain.BoosterGrant{
		grant("g3", d3.ID, 10000, 0, 5),
		grant("g1", d1.ID, 10000, 0, 5),
		grant("g2", d2.ID, 10000, 0, 5),
	}
	snap := snapshot("catalog-7", d3, d1, d2)
	first, err := eval.Evaluate(round(1000, 400), grants, snap, eval.RGContext{})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 50; i++ {
		shuffled := append([]domain.BoosterGrant(nil), grants...)
		rng.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
		got, err := eval.Evaluate(round(1000, 400), shuffled, snap, eval.RGContext{})
		if err != nil || got.TraceHash != first.TraceHash {
			t.Fatalf("run %d hash=%s want=%s err=%v", i, got.TraceHash, first.TraceHash, err)
		}
	}
	if len(grants) != 3 || grants[0].ID != "g3" {
		t.Fatal("Evaluate mutated caller's grant slice")
	}
}

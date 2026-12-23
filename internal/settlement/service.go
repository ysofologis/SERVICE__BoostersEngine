// Package settlement orchestrates atomic round ingestion: idempotency,
// sorted account/grant locks, pure evaluation, double-entry postings, decision
// trace and outbox events all commit in one storage.Tx.
package settlement

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/ysofologis/web3_boosters/internal/domain"
	"github.com/ysofologis/web3_boosters/internal/eval"
	"github.com/ysofologis/web3_boosters/internal/ledger"
	"github.com/ysofologis/web3_boosters/internal/money"
	"github.com/ysofologis/web3_boosters/internal/outbox"
	"github.com/ysofologis/web3_boosters/internal/storage"
)

var ErrInvalidSettlement = errors.New("invalid settlement request")

// Input combines a round, currency, idempotency identifiers and responsible-gambling context.
type Input struct {
	eval.Round
	Currency       string
	TransactionID  string
	IdempotencyKey string
	RG             eval.RGContext
}

// Result reports the committed or replayed transaction and its decision trace.
type Result struct {
	TransactionID string
	Trace         eval.DecisionTrace
	Replayed      bool
	PostingIDs    []string
}

// Service settles rounds atomically across grants, balances, postings, traces and outbox.
type Service struct {
	Store storage.Store
	Now   func() time.Time
}

// NewService creates a settlement Service over a unified Store.
func NewService(store storage.Store) *Service {
	return &Service{Store: store, Now: time.Now}
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (in Input) validate() error {
	if in.TenantID == "" || in.GameID == "" || in.RoundID == "" || in.PlayerID == "" ||
		in.TransactionID == "" || in.IdempotencyKey == "" {
		return ErrInvalidSettlement
	}
	if _, err := money.New(in.StakeMinor, in.Currency); err != nil || in.StakeMinor <= 0 {
		return ErrInvalidSettlement
	}
	if _, err := money.New(in.PayoutMinor, in.Currency); err != nil || in.PayoutMinor < 0 {
		return ErrInvalidSettlement
	}
	if !in.Wallet.Valid() {
		return ErrInvalidSettlement
	}
	return nil
}

func requestHash(in Input) (string, error) {
	b, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

type accountsFor struct {
	playerReal  string
	playerBonus string
	house       string
}

func accountIDs(in Input) accountsFor {
	return accountsFor{
		playerReal:  fmt.Sprintf("%s:player:%s:REAL:%s", in.TenantID, in.PlayerID, in.Currency),
		playerBonus: fmt.Sprintf("%s:player:%s:BONUS:%s", in.TenantID, in.PlayerID, in.Currency),
		house:       fmt.Sprintf("%s:HOUSE:REAL:%s", in.TenantID, in.Currency),
	}
}

// SettleRound locks accounts and grants in sorted order, evaluates, posts and traces in one transaction.
func (s *Service) SettleRound(ctx context.Context, in Input) (Result, error) {
	if err := in.validate(); err != nil {
		return Result{}, err
	}
	reqHash, err := requestHash(in)
	if err != nil {
		return Result{}, err
	}
	now := s.now()
	var result Result

	err = s.Store.WithTx(ctx, func(tx storage.Tx) error {
		// 1. Fast-path idempotency.
		replay, err := checkIdempotency(ctx, tx, in, reqHash)
		if err != nil {
			return err
		}
		if replay != nil {
			result = *replay
			return nil
		}

		// 2. Lock accounts in sorted ID order (deadlock prevention).
		acct := accountIDs(in)
		ids := []string{acct.playerReal, acct.playerBonus, acct.house}
		sort.Strings(ids)
		meta := map[string]struct {
			owner  string
			wallet ledger.WalletClass
		}{
			acct.playerReal:  {in.PlayerID, ledger.WalletReal},
			acct.playerBonus: {in.PlayerID, ledger.WalletBonus},
			acct.house:       {"HOUSE", ledger.WalletReal},
		}
		accounts := make(map[string]*ledger.Account)
		for _, id := range ids {
			acc, err := tx.GetOrCreateAccount(ctx, in.TenantID, id,
				meta[id].owner, meta[id].wallet, in.Currency)
			if err != nil {
				return err
			}
			accounts[id] = acc
		}

		// 3. Re-check idempotency after row locks (skill: READ COMMITTED snapshot).
		replay, err = checkIdempotency(ctx, tx, in, reqHash)
		if err != nil {
			return err
		}
		if replay != nil {
			result = *replay
			return nil
		}

		// 4. Build deterministic catalog snapshot and lock player's grants in sorted order.
		defs, err := tx.ListDefinitions(ctx, in.TenantID)
		if err != nil {
			return err
		}
		defMap := make(map[string]domain.BoosterDefinition, len(defs))
		for _, d := range defs {
			defMap[d.ID] = d
		}
		catalogVersion := versionHash(defs)
		catalog := eval.CatalogSnapshot{Version: catalogVersion, Definitions: defMap}

		grants, err := tx.ListGrants(ctx, in.TenantID, in.PlayerID)
		if err != nil {
			return err
		}
		sort.Slice(grants, func(i, j int) bool { return grants[i].ID < grants[j].ID })
		lockedGrants := make([]domain.BoosterGrant, 0, len(grants))
		for _, g := range grants {
			lg, err := tx.GetGrantForUpdate(ctx, in.TenantID, g.ID)
			if err != nil {
				return err
			}
			lockedGrants = append(lockedGrants, *lg)
		}
		replay, err = checkIdempotency(ctx, tx, in, reqHash)
		if err != nil {
			return err
		}
		if replay != nil {
			result = *replay
			return nil
		}

		// 5. Pure evaluation on freshly locked state.
		trace, err := eval.Evaluate(in.Round, lockedGrants, catalog, in.RG)
		if err != nil {
			return err
		}

		// 6. Consume grants (caps, rounds, state) and emit booster events.
		byID := make(map[string]*domain.BoosterGrant, len(lockedGrants))
		for i := range lockedGrants {
			byID[lockedGrants[i].ID] = &lockedGrants[i]
		}
		for _, ap := range trace.Applied {
			g := byID[ap.GrantID]
			if g == nil {
				return ErrInvalidSettlement
			}
			g.SpentMinor += ap.AdjustmentMinor
			g.RemainingRounds--
			if g.RemainingRounds == 0 || g.SpentMinor >= g.CapMinor {
				g.State = domain.GrantExhausted
			}
			g.Version++
			if err := tx.UpdateGrant(ctx, *g); err != nil {
				return err
			}
			ev, err := outbox.New(in.TenantID, "booster.applied", "grant", g.ID,
				map[string]any{"grant_id": g.ID, "round_id": in.RoundID,
					"definition_id": ap.DefinitionID, "campaign_id": g.CampaignID,
					"wallet_class": string(ap.Wallet), "adjustment_minor": ap.AdjustmentMinor}, now)
			if err != nil {
				return err
			}
			if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
				return err
			}
			if g.State == domain.GrantExhausted {
				ev, err := outbox.New(in.TenantID, "booster.exhausted", "grant", g.ID, g, now)
				if err != nil {
					return err
				}
				if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
					return err
				}
			}
		}

		// 7. Build balanced double-entry transaction.
		playerReal := acct.playerReal
		playerBonus := acct.playerBonus
		house := acct.house
		entries := []ledger.Entry{
			{AccountID: playerReal, Wallet: ledger.WalletReal, Currency: in.Currency,
				Amount: -in.StakeMinor, Reason: ledger.ReasonRoundStake},
			{AccountID: house, Wallet: ledger.WalletReal, Currency: in.Currency,
				Amount: in.StakeMinor, Reason: ledger.ReasonRoundStake},
		}
		if in.PayoutMinor > 0 {
			entries = append(entries,
				ledger.Entry{AccountID: house, Wallet: ledger.WalletReal, Currency: in.Currency,
					Amount: -in.PayoutMinor, Reason: ledger.ReasonRoundPayout},
				ledger.Entry{AccountID: playerReal, Wallet: ledger.WalletReal, Currency: in.Currency,
					Amount: in.PayoutMinor, Reason: ledger.ReasonRoundPayout})
		}
		for _, ap := range trace.Applied {
			if ap.AdjustmentMinor <= 0 {
				continue
			}
			creditAccount := playerReal
			creditWallet := ledger.WalletReal
			if ap.Wallet == ledger.WalletBonus {
				creditAccount = playerBonus
				creditWallet = ledger.WalletBonus
			}
			entries = append(entries,
				ledger.Entry{AccountID: house, Wallet: ledger.WalletReal, Currency: in.Currency,
					Amount: -ap.AdjustmentMinor, Reason: ledger.ReasonBoosterPayout},
				ledger.Entry{AccountID: creditAccount, Wallet: creditWallet, Currency: in.Currency,
					Amount: ap.AdjustmentMinor, Reason: ledger.ReasonBoosterPayout})
		}
		ledgerTx := ledger.Transaction{
			TenantID: in.TenantID, TransactionID: in.TransactionID,
			IdempotencyKey: in.IdempotencyKey, RoundID: in.RoundID, Entries: entries,
		}
		if err := ledger.ValidateTransaction(ledgerTx); err != nil {
			return err
		}

		// 8. Apply checked deltas to locked accounts.
		deltas := make(map[string]int64)
		for _, e := range entries {
			deltas[e.AccountID] += e.Amount
		}
		updated := make([]ledger.Account, 0, len(ids))
		for _, id := range ids {
			acc := accounts[id]
			sum, err := money.Add(money.MustNew(acc.Balance, in.Currency),
				money.MustNew(deltas[id], in.Currency))
			if err != nil {
				return err
			}
			if sum.Minor < 0 {
				return fmt.Errorf("%w: account %s balance %d + %d",
					ledger.ErrInsufficientFunds, id, acc.Balance, deltas[id])
			}
			acc.Balance = sum.Minor
			acc.Version++
			acc.UpdatedAt = now
			if err := tx.UpdateAccount(ctx, acc); err != nil {
				return err
			}
			updated = append(updated, *acc)
		}

		// 9. Write postings, decision trace and outbox events atomically.
		postings := make([]ledger.Posting, 0, len(entries))
		for i, e := range entries {
			postings = append(postings, ledger.Posting{
				ID:             fmt.Sprintf("%s:%s:%d", in.TenantID, in.TransactionID, i),
				TenantID:       in.TenantID,
				TransactionID:  in.TransactionID,
				AccountID:      e.AccountID,
				Wallet:         e.Wallet,
				Currency:       e.Currency,
				Amount:         e.Amount,
				Reason:         e.Reason,
				IdempotencyKey: in.IdempotencyKey,
				RoundID:        in.RoundID,
				CreatedAt:      now,
			})
		}
		if err := ledger.CheckConservation(postings); err != nil {
			return err
		}
		if err := ledger.CheckPostingRules(postings); err != nil {
			return err
		}
		if err := ledger.CheckSolvency(updated); err != nil {
			return err
		}
		if err := tx.InsertPostings(ctx, postings); err != nil {
			return err
		}
		decisionJSON, err := json.Marshal(trace)
		if err != nil {
			return err
		}
		if err := tx.InsertDecisionTrace(ctx, in.TenantID, in.RoundID,
			catalogVersion, trace.TraceHash, decisionJSON); err != nil {
			return err
		}
		ev, err := outbox.New(in.TenantID, "round.settled", "round", in.RoundID,
			map[string]any{"transaction_id": in.TransactionID, "round_id": in.RoundID,
				"player_id": in.PlayerID, "game_id": in.GameID, "currency": in.Currency,
				"wallet_class": string(in.Wallet), "stake_minor": in.StakeMinor,
				"payout_minor":           in.PayoutMinor,
				"total_adjustment_minor": trace.TotalAdjustmentMinor,
				"trace_hash":             trace.TraceHash, "catalog_version": catalogVersion}, now)
		if err != nil {
			return err
		}
		if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		ev, err = outbox.New(in.TenantID, "decision.trace", "round", in.RoundID, trace, now)
		if err != nil {
			return err
		}
		if err := tx.InsertOutboxEvent(ctx, ev); err != nil {
			return err
		}
		if err := tx.InsertIdempotencyRecord(ctx, ledger.IdempotencyRecord{
			TenantID: in.TenantID, Key: in.IdempotencyKey,
			TransactionID: in.TransactionID, RequestHash: reqHash, CreatedAt: now,
		}); err != nil {
			return err
		}

		idsOut := make([]string, len(postings))
		for i, p := range postings {
			idsOut[i] = p.ID
		}
		result = Result{TransactionID: in.TransactionID, Trace: trace, PostingIDs: idsOut}
		return nil
	})
	return result, err
}

// GetDecisionTrace retrieves the stored hash and JSON decision for a round.
func (s *Service) GetDecisionTrace(ctx context.Context, tenantID, roundID string) (string, []byte, error) {
	var hash string
	var decision []byte
	err := s.Store.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		hash, decision, err = tx.GetDecisionTrace(ctx, tenantID, roundID)
		return err
	})
	return hash, decision, err
}

func checkIdempotency(ctx context.Context, tx storage.Tx, in Input, reqHash string) (*Result, error) {
	byKey, err := tx.GetIdempotencyRecord(ctx, in.TenantID, in.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	byTx, err := tx.GetTransactionByID(ctx, in.TenantID, in.TransactionID)
	if err != nil {
		return nil, err
	}
	rec := byKey
	if rec == nil {
		rec = byTx
	}
	if rec == nil {
		return nil, nil
	}
	if rec.TransactionID != in.TransactionID || rec.Key != in.IdempotencyKey || rec.RequestHash != reqHash {
		return nil, ledger.ErrIdempotencyConflict
	}
	_, decision, err := tx.GetDecisionTrace(ctx, in.TenantID, in.RoundID)
	if err != nil {
		return nil, err
	}
	var trace eval.DecisionTrace
	if err := json.Unmarshal(decision, &trace); err != nil {
		return nil, err
	}
	return &Result{TransactionID: in.TransactionID, Trace: trace, Replayed: true}, nil
}

func versionHash(defs []domain.BoosterDefinition) string {
	sorted := append([]domain.BoosterDefinition(nil), defs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	b := []byte{}
	for _, d := range sorted {
		b = append(b, fmt.Sprintf("%s:%d;", d.ID, d.Version)...)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

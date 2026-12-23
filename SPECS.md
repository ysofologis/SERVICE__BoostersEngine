# SPECS.md — Functional Specification

This document specifies the contracts, invariants and behaviour of `SERVICE__BoostersEngine`. Business rationale lives in `PRODUCT.md`; sequencing lives in `IMPLEMENTATION.md`. The durable case record is `cases/web3_boosters/CASE.md` in the `nanobot-1` workspace.

## 1. Conventions

- **Money:** `int64` minor units, one currency per transaction. Checked arithmetic via `math/big`; floats are forbidden in settlement paths. Currency pattern `^[A-Z0-9]{3,16}$` (e.g. `EUR`, `USDC`).
- **Signed amounts:** positive = credit, negative = debit. Every posting has `Amount != 0`.
- **Identifiers:** globally unique database primary keys are prefixed with `tenant_id` (`postings.id = tenant:transaction:seq`). `transaction_id` is unique per tenant.
- **Time:** UTC everywhere; events carry `occurred_at` as `TIMESTAMPTZ`.
- **Errors:** typed domain errors (`ErrUnbalanced`, `ErrInvalidTransaction`, `ErrInsufficientFunds`, `ErrBonusCashOut`, `ErrAccountNotFound`, `ErrIdempotencyConflict`, `ErrVersionConflict`) mapped to stable gRPC/HTTP codes.

## 2. Invariants

| ID | Invariant | Enforcement |
|---|---|---|
| I1 | Σ postings = 0 per `(tenant_id, currency)` | `ValidateTransaction` + `CheckConservation` + DB transaction |
| I2 | No negative account balance; `BONUS` cannot cash out | `Service.Post` solvency check, `CHECK (balance_minor >= 0)`, `CHECK (reason <> 'WITHDRAWAL' OR wallet_class = 'REAL')` |
| I3 | Exactly-once settlement per `(tenant_id, transaction_id)` | Unique `(tenant_id, key)` and `(tenant_id, transaction_id)`, pre-lock and post-lock idempotency checks, canonical SHA-256 request hash |
| I4 | `spent_minor ≤ cap_minor`, `rounds_used ≤ granted_rounds`, `now ≤ expires_at` | Row-locked grant checks inside evaluation/settlement transaction (Step 3–4) |
| I5 | Evaluation is a pure deterministic function of `(round, grants, catalog_version)` | `internal/eval` with golden fixtures + property tests (Step 3) |
| I6 | Tenant isolation on every read and write | Tenant predicates in repository layer, tenant claim vs header verification, cross-tenant tests |
| I7 | No campaign or grant budget oversell | `SELECT ... FOR UPDATE` on grant/campaign rows inside settlement transaction |
| I8 | Outbox event committed atomically with ledger mutation | `outbox_events` insert inside `ledger.Service.Post` transaction; relay publishes with `event_id` dedupe |

## 3. Domain model

### 3.1 Implemented in Step 1

```text
Account            { id, tenant_id, owner_id, wallet_class, currency, balance_minor, version, updated_at }
Entry              { account_id, wallet_class, currency, amount(int64 signed), reason }
Posting            { id, tenant_id, transaction_id, account_id, wallet_class, currency,
                     amount, reason, idempotency_key, round_id, created_at }
Transaction        { tenant_id, transaction_id, idempotency_key, round_id, entries[] }
IdempotencyRecord  { tenant_id, key, transaction_id, request_hash, created_at }
outbox.Event       { event_id, tenant_id, occurred_at, schema_version, aggregate_type,
                     aggregate_id, event_type, payload }
```

`WalletClass` ∈ `{REAL, BONUS}`. `EntryReason` ∈ `{ROUND_STAKE, ROUND_PAYOUT, BOOSTER_COST, BOOSTER_PAYOUT, BONUS_EXPIRE, WITHDRAWAL}`.

### 3.2 Planned in Steps 2–4

```text
Tenant             { id, slug, default_currency, status, created_at }
Player             { tenant_id, external_player_id, vip_tier, country, created_at }
BoosterDefinition  { id, tenant_id, version, type, params, eligibility, stacking_group,
                     priority, status }      -- immutable once published
Campaign           { id, tenant_id, definition_ids[], targeting_rules, budget_minor,
                     spent_minor, starts_at, ends_at, status }
BoosterGrant       { id, tenant_id, player_id, definition_id, campaign_id, state,
                     remaining_rounds, cap_minor, spent_minor, expires_at, activation_key }
RoundSettlement    { tenant_id, game_id, round_id, player_id, stake_minor, payout_minor,
                     wallet_class, occurred_at }
DecisionTrace      { id, tenant_id, round_id, catalog_version, applied_grant_ids[],
                     skipped_reasons[], adjustment_minor, trace_hash }
```

### 3.3 State machines

**Grant:** `PENDING → ACTIVE → {EXHAUSTED, EXPIRED, CANCELED, REVOKED}`. No transition out of terminal states. `REVOKED` also permitted from `PENDING`.

**Campaign:** `DRAFT → ACTIVE → {COMPLETED, BUDGET_EXHAUSTED, CANCELED}`.

**Definition:** `DRAFT → PUBLISHED → RETIRED`; publishing creates an immutable version.

## 4. Functional requirements

| ID | Requirement | Acceptance criteria |
|---|---|---|
| FR-01 | Versioned booster catalog CRUD | Editing a published definition creates `version+1`; existing grants remain bound to their original version |
| FR-02 | Campaign management | Targeting by VIP tier, country, game group; budget > 0; atomic burn (I7) |
| FR-03 | Grant activation/revocation | `Grant` with `Idempotency-Key` activates once; `Revoke` records reason; expiry is lazy + queryable |
| FR-04 | Five booster types | `WIN_MULTIPLIER`, `CASHBACK`, `FREE_SPINS`, `POINTS_BOOST`, `WAGER_REBATE` per `PRODUCT.md` |
| FR-05 | Deterministic evaluation | `Evaluate` is pure; returns `DecisionTrace`; identical inputs yield identical `trace_hash` (I5) |
| FR-06 | Stacking policy | `stacking_group` exclusion + ascending `priority`; cap application order fixed |
| FR-07 | Atomic round settlement | Single transaction: idempotency check → sorted account locks → evaluate → grant/campaign locks → trace → balanced postings → outbox (I1,I2,I3,I4,I7,I8) |
| FR-08 | Responsible-gambling pre-checks | Limits and self-exclusion checked before booster application; emit `RG_LIMIT` skip reason |
| FR-09 | Provider callback tolerance | Duplicate, retried and bounded out-of-order round callbacks; late duplicate returns stored decision without new postings |
| FR-10 | Event emission | `booster.granted`, `booster.applied`, `booster.exhausted`, `campaign.budget_exhausted`, `round.settled`, `decision.trace` on tenant-scoped JetStream subjects |
| FR-11 | ClickHouse projections | RTP, booster uplift, bonus liability, campaign burn, skip-reason distribution |
| FR-12 | Reconciliation | Periodic PG-vs-CH aggregate comparison with drift metric |
| FR-13 | Audit/observability | Decision trace retrievable by `(tenant_id, round_id)`; OTel spans across ingest → evaluate → ledger → outbox → sink |
| FR-14 | Operator read API | Tenant-scoped reads of grants, traces, postings, campaign burn, reconciliation status |

### 4.1 Evaluation specification (Step 3)

```go
func Evaluate(round RoundSettlement, grants []BoosterGrant, catalog CatalogSnapshot) DecisionTrace
```

- **Purity:** no DB, clock, broker, or randomness. Round timestamp and catalog version are inputs.
- **Skip reasons:** `INELIGIBLE_GAME`, `BELOW_MIN_BET`, `ABOVE_MAX_BET`, `CAP_REACHED`, `NO_ROUNDS_LEFT`, `EXPIRED`, `STACKING_CONFLICT`, `RG_LIMIT`, `NOT_ACTIVE`.
- **Order:** filter by eligibility and RG checks → sort eligible grants by `(priority, grant_id)` → skip conflicting `stacking_group` → compute integer adjustments with checked arithmetic → apply caps in deterministic order.
- **Trace hash:** SHA-256 over canonical JSON of `(round_id, catalog_version, sorted applied_grant_ids, skip_reasons, adjustment_minor)`.

### 4.2 Settlement transaction sequence (Step 4)

1. Validate transaction and compute canonical `request_hash`.
2. Fast-path idempotency lookup by key and by `transaction_id`.
3. Aggregate per-account deltas, sort account IDs, `SELECT ... FOR UPDATE` in sorted order (deadlock prevention).
4. **Re-check** idempotency by key and `transaction_id` after locks; replay on exact match, conflict otherwise.
5. Evaluate boosters (pure), lock grant/campaign rows, enforce caps and budgets.
6. Update balances with optimistic `version` check; insert postings, decision trace, `outbox_events`, `idempotency_keys`.
7. Commit. Publish to JetStream only after commit, deduped on `event_id`.

## 5. API surface (Steps 2–4)

**gRPC (primary):** `BoosterCatalogService`, `CampaignService`, `GrantService`, `SettlementService.SettleRound`, `AuditService.GetDecisionTrace`. REST equivalents at `/v1/...` via grpc-gateway or chi.

**Required headers on mutations:** tenant identity via verified JWT claim; `X-Tenant-ID` must match the claim; `Idempotency-Key` required on `SettleRound` and `Grant`.

**Error mapping:** `ErrInvalidTransaction`/`ErrUnbalanced` → `INVALID_ARGUMENT` (400), `ErrInsufficientFunds` → `FAILED_PRECONDITION` (409), `ErrBonusCashOut` → `PERMISSION_DENIED` (403), `ErrIdempotencyConflict` → `ABORTED` (409), `ErrAccountNotFound` → `NOT_FOUND` (404).

**Event envelope:** `event_id` (UUIDv4), `tenant_id`, `occurred_at`, `schema_version` (1), `aggregate_type`, `aggregate_id`, `event_type`, `payload` (JSON). Consumers dedupe on `event_id`.

## 6. ClickHouse schema (Step 5)

Ingest: `outbox_events` → relay → `boosters.v1.<tenant>.<event_type>` (NATS JetStream) → Go sink with batched inserts and `event_id` dedupe.

| Table / view | Grain | Purpose |
|---|---|---|
| `round_settlements` | `event_id` | stake, payout, booster adjustment, wallet class |
| `booster_applications` | `event_id` | grant/definition/campaign, amount or skip reason |
| `campaign_burn` (MV) | `(tenant_id, campaign_id, minute)` | cumulative budget consumption |
| `effective_rtp` (MV) | `(tenant_id, game_id, campaign_id, window)` | `(payout + adjustment) / stake` |
| `reconciliation_snapshots` | `(tenant_id, bucket, checked_at)` | `pg_total`, `ch_total`, `drift_minor` |

ClickHouse is a downstream projection only; it is never authoritative for money.

## 7. Non-functional requirements

| ID | Requirement | Gate |
|---|---|---|
| NR-01 | One-command startup | `docker compose up -d --wait` healthy |
| NR-02 | Deterministic race-clean tests | `go test ./... -race -count=1` |
| NR-03 | Concurrency/budget contention | Parallel duplicate + budget-limit tests |
| NR-04 | Crash consistency | Fault injection between posting commit and relay publish; relay recovers |
| NR-05 | Reproducible load proof | k6 command, commit, hardware and resulting percentiles in README |
| NR-06 | Observability | OTel traces, Prometheus metrics, Grafana dashboard |
| NR-07 | Security baseline | JWT/header match, validation, no secrets in logs, PII redaction |
| NR-08 | Documentation | README, ADRs, Mermaid diagram, 2–3 page technical writeup |

## 8. Current conformance (Step 1 complete)

Implemented and verified: `internal/money`, `internal/ledger` (`ValidateTransaction`, `CheckConservation`, `CheckSolvency`, `CheckPostingRules`, `Service.Post`), `internal/outbox`, `internal/ledger/memory`, `internal/ledger/postgres`, `deployments/postgres/001_init.sql`, health server. Conforms to I1, I2, I3, I6, I8 and FR-07's money primitives; remaining requirements are scheduled in `IMPLEMENTATION.md`.

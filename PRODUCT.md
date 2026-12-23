# PRODUCT.md — Business Requirements

## 1. Product purpose

`SERVICE__BoostersEngine` (local workspace `web3_boosters`) is a portfolio-grade **multi-tenant promotional ("Boosters") backend for iGaming platforms**, with real-time ClickHouse analytics over player-activity events.

It exists to demonstrate production-grade engineering for the exact problem domain of the operator's target roles:

- **Playson — Senior Backend Engineer (Boosters):** backend systems for promotional features, performance/scalability, ClickHouse, gambling domain, application security.
- **Block Labs — Senior/Staff Backend Engineer (Go):** high-volume multi-tenant player platforms, explicit correctness guarantees for balances and player-facing decisions, player-activity streams, rules/decisioning systems, event-driven messaging, white-label APIs.

The product is **platform infrastructure, not a casino game**. Its value is provable correctness of money movement and promotion decisions under concurrency, faults, and multi-tenant isolation.

## 2. Actors and stakeholders

| Actor | Needs |
|---|---|
| **Operator tenant admin** | Define and version booster catalogs, run time-bounded campaigns with budgets, grant boosters to player segments, inspect spend and decisions |
| **Player** | Receives booster grants and sees deterministic, consistent outcomes; protected by responsible-gambling limits |
| **Game provider / round simulator** | Delivers round settlements with duplicate and retried callbacks |
| **Risk / compliance analyst** | Retrieves an audit-grade decision trail for any player-facing decision; reviews abuse flags and responsible-gambling enforcement |
| **Platform SRE** | Operates the service with health/readiness checks, traces, metrics, outbox lag and reconciliation drift alerts |

## 3. Business goals

| ID | Goal | Why it matters |
|---|---|---|
| G1 | Every promotion decision is deterministic and auditable | Regulated iGaming requires explaining *why* a player won, lost, or was denied a bonus |
| G2 | Money correctness is never delegated to the analytics store | Balances must remain exact under duplicate callbacks, crashes, and concurrent bets |
| G3 | One deployment can serve multiple white-label operators | Block Labs and Playson both operate multi-tenant / white-label platforms |
| G4 | Promotions cannot exceed their approved budget or a player's grant cap | Uncapped boosters are a direct financial loss for an operator |
| G5 | Responsible-gambling limits are enforced before a booster is applied | A promotion must never bypass a player's protection limits |
| G6 | Operators get near-real-time visibility into RTP, booster uplift, bonus liability and campaign burn | Promotional performance is measured continuously, not in batch reports |

## 4. Explicit non-goals (v1)

- No real money, deposits, withdrawals, or publicly reachable gambling endpoint. All balances are synthetic / play-money.
- No Solidity, chain RPC, wallet custody, or token bridging (see Case §9, naming decision).
- No slot math, RNG, or game content; rounds come from a synthetic provider simulator.
- No KYC/AML vendor integration, no ML fraud scoring (deterministic velocity rules only).
- No player-facing web UI; the deliverable is an API service plus evidence artefacts.

## 5. Business domain rules

**Wallets.** Every account is scoped to a tenant, an owner, a currency, and a wallet class: `REAL` or `BONUS`. Bonus funds may be staked and won with, but **cannot be cashed out**. Real and bonus balances are tracked separately in integer minor units (e.g. cents), never floating point.

**Catalog versioning.** A booster definition is immutable once published. Editing creates a new version; grants already issued stay bound to the version they were granted under, so historical decisions remain reproducible.

**Campaigns.** A campaign packages booster definitions with targeting (VIP tier, country, game group), a time window, and a maximum budget. Once the budget is exhausted, no further grants or applications from that campaign are accepted.

**Booster types (v1):**
1. `WIN_MULTIPLIER` — multiplies a winning payout by a factor, up to a maximum payout cap.
2. `CASHBACK` — returns a percentage of net loss, capped.
3. `FREE_SPINS` — grants a number of spins at a defined stake, with a win cap.
4. `POINTS_BOOST` — multiplies leaderboard/points accrual.
5. `WAGER_REBATE` — returns a percentage of stake to the bonus wallet.

**Grant lifecycle.** `PENDING → ACTIVE → EXHAUSTED | EXPIRED | CANCELED | REVOKED`. Terminal states are final. A grant carries a remaining-round count, a payout cap, and an expiry time.

**Stacking.** Multiple boosters may apply to one round only if their stacking policy allows it; mutually exclusive groups never co-apply. Order of application is fixed by priority and catalog version, never by map iteration or arrival order.

**Responsible gambling.** Deposit/loss/wager limits and self-exclusion are checked *before* booster application. A booster cannot override them; a blocked decision records an `RG_LIMIT` reason.

## 6. Business requirements

| ID | Requirement | Acceptance criterion |
|---|---|---|
| BR-01 | Operators are isolated | No action by tenant A may read, mutate, or deduct from tenant B's players, grants, budgets, or balances |
| BR-02 | Bonus funds cannot be withdrawn | Any cash-out of a `BONUS` wallet is rejected at validation and database constraint level |
| BR-03 | Balance conservation | Every money movement has equal debits and credits; total postings per tenant and currency net to zero |
| BR-04 | Exactly-once round settlement | A provider retry or duplicate callback, even concurrent and with a different idempotency key, settles a round at most once |
| BR-05 | Grants respect caps and expiry | No grant pays beyond its cap, grants no more rounds than issued, or applies after expiry |
| BR-06 | Campaigns respect budgets | Concurrent rounds cannot oversell a campaign budget |
| BR-07 | Decisions are reproducible | Given the same round, grants, and catalog version, the same decision and adjustment always result |
| BR-08 | Every decision has an audit trail | Any player-facing decision is retrievable with the rules applied, skip reasons, and a deterministic trace hash |
| BR-09 | Responsible gambling takes precedence | Limit or self-exclusion violations block booster application and are recorded |
| BR-10 | Analytics are timely and reconcilable | ClickHouse reflects settled events with measurable lag; sustained drift from PostgreSQL is alerted, not silently ignored |
| BR-11 | Outbox events are never lost on crash | An event describing a committed state change is written in the same transaction and published by a recoverable relay |
| BR-12 | Full demo reproducibility | All published benchmark and test claims trace to a command, commit, and hardware in the repository |

## 7. Portfolio success criteria

A hiring manager reviewing the repository should be able to verify, without taking the operator's word for it:

1. Invariant tests for conservation, solvency, idempotency, caps, tenant isolation, and outbox commit (`go test ./... -race -count=1`).
2. A real PostgreSQL integration test exercising `FOR UPDATE`, unique constraints, and concurrent duplicate callbacks.
3. A ClickHouse projection with a reconciliation worker that demonstrates the primary-vs-analytical boundary.
4. An event-driven architecture (PostgreSQL outbox → NATS JetStream → ClickHouse) with observability.
5. Documentation that maps each requirement to concrete code, tests, and measured runs.

## 8. Constraints and risks

| Risk | Mitigation |
|---|---|
| Regulatory exposure from a public iGaming demo | Play-money only, synthetic provider, no real-money endpoint; explicitly labelled as a technical demo |
| Bonus abuse / farming | Deterministic velocity, bet, and grant-limit rules; suspicious activity flagged for review (ML deferred) |
| "Web3" expectation vs no Solidity | Public repo named `SERVICE__BoostersEngine`; event schema designed for future on-chain ingestion without claiming on-chain settlement |
| ClickHouse lag interpreted as corruption | Reconciliation distinguishes transient lag from sustained drift and reports a metric |
| Out-of-order provider callbacks | Bounded reordering and duplicate tolerance in v1; reversal postings deferred (see Case §9) |

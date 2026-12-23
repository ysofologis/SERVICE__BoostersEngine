# ADR 0001 — Double-entry ledger in PostgreSQL with a transactional outbox

**Status:** Accepted (Step 1)

## Context

Boosters change player-facing balances (booster purchase, win multiplier payout, cashback, free-spin winnings). The Block Labs JD requires "explicit correctness guarantees for balances", and Playson requires promotional backend performance and ClickHouse analytics. ClickHouse is optimised for high-throughput aggregation, not for transactional updates under contention.

## Decision

- All money movements are append-only `postings` in PostgreSQL, written in balanced pairs (net zero per tenant and currency), in integer minor units. No float columns or float arithmetic in settlement paths.
- Account balances are updated in the same transaction as postings, protected by `SELECT ... FOR UPDATE` plus an optimistic `version` check.
- An `outbox_events` row is inserted in that same transaction. A separate relay publishes events to NATS JetStream; ClickHouse is a downstream projection and is never authoritative for money.
- Idempotency is enforced on both `(tenant_id, key)` and `(tenant_id, transaction_id)` so duplicate provider callbacks with different keys cannot double-post.

## Consequences

Postgres is the write bottleneck for settlement; horizontal scale comes from tenant/account sharding if needed later. ClickHouse can lag, so a reconciliation worker compares aggregates and reports drift. The outbox relay must be idempotent on `event_id`, which every consumer keyed on the event envelope provides.

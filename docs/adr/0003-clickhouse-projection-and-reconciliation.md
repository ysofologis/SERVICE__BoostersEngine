# ADR 0003 — ClickHouse as a downstream projection, never authoritative

**Status:** Accepted (Step 5)

## Context

Promotional analytics (effective RTP, bonus liability, campaign burn, skip-reason distribution) require high-volume aggregation over player-activity events. Transactional correctness under concurrency belongs in PostgreSQL.

## Decision

- ClickHouse `ReplacingMergeTree` tables store projected events keyed by `(tenant_id, event_id)`; materialized views aggregate `effective_rtp`, `campaign_burn` and `skip_reason_distribution`.
- The sink writes via ClickHouse's HTTP `JSONEachRow` interface with batched inserts and acknowledges JetStream messages only after a successful write.
- `reconcile.Service` compares PostgreSQL authoritative totals (settled rounds, player stake debits, player booster credits, grants) against `FINAL` ClickHouse totals, persists `reconciliation_snapshots`, and exposes Prometheus drift gauges.

## Consequences

ClickHouse may lag during incidents; drift metrics distinguish transient lag from sustained divergence. All published analytic values are reproducible from outbox events stored in PostgreSQL.

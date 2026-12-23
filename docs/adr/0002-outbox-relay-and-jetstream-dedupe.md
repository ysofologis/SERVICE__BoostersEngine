# ADR 0002 — Transactional outbox with JetStream MsgId deduplication

**Status:** Accepted (Steps 4–5)

## Context

Settlement commits balances, postings, grants and decision traces in PostgreSQL. Publishing to NATS before commit risks events for rolled-back transactions; publishing after commit without a durable log risks losing events on crash.

## Decision

- Insert `outbox_events` rows inside the settlement transaction (`WithTx`).
- `relay.Relay` polls unpublished rows, publishes the full `outbox.Event` envelope on `boosters.v1.<tenant>.<event_type>` with `jetstream.WithMsgID(ev.EventID)`, then marks `published_at`.
- The relay retries transient broker failures on its next tick rather than exiting.
- Consumers deduplicate on `event_id` (JetStream MsgId window plus ClickHouse `ReplacingMergeTree`).

## Consequences

Delivery is at-least-once; a crash between publish and `published_at` causes a republish with the same MsgID, which JetStream deduplicates. Outbox lag is the operational signal to monitor, and reconciliation detects any sustained consumer-side loss.

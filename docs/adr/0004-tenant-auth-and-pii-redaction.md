# ADR 0004 — Tenant claim enforcement and outbox-boundary PII redaction

**Status:** Accepted (Step 6)

## Context

A multi-tenant promotional platform must prevent cross-tenant reads/mutations and must not leak player identifiers into broker topics or analytical tables.

## Decision

- HS256 JWTs carry a `tenant_id` claim; the authenticated claim must equal `X-Tenant-ID` / `x-tenant-id` metadata. An empty `AUTH_HMAC_KEY` is local demo mode only.
- Verified tenant identity is carried in request context (`internal/tenant`) and every RPC calls `tenant.Require(ctx, req.TenantId)`.
- `Redactor` deterministically pseudonymises `player_id`, `account_id`, `owner_id`, `external_player_id` and any `<tenant>:player:<id>` substring in **all** outbox payload strings at both store implementations, before the relay can read them.
- Structured audit logs record player-facing actions with redacted aggregate IDs and decision hashes.

## Consequences

Analytics retain stable pseudonyms for correlation without exposing raw player IDs. PII redaction cannot be bypassed by adding a new event producer, because it sits at the persistence boundary.

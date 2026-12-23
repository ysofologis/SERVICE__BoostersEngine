# Security controls (Step 6)

## Threat model

The service handles player-facing monetary decisions for multiple white-label operators in a play-money demo. The primary risks are cross-tenant data access, forged tenant identity, duplicate/oversized settlement traffic, PII leakage into analytics/broker events, and vulnerable dependencies.

## Controls

| Control | Implementation | Verification |
|---|---|---|
| Tenant authentication | HS256 JWT with `tenant_id` claim (`internal/security/auth.go`); `X-Tenant-ID` / gRPC `x-tenant-id` must equal the claim | `TestAuthenticatorJWTAndTenantClaim`, `TestRESTAuthTenantClaimAndRateLimit` |
| Tenant context propagation | `internal/tenant` carries the verified ID in context; every RPC calls `tenant.Require(ctx, req.TenantId)` | `TestCrossTenantRPCIsolation`, `TestTenantIsolationAndOutboxPIIRedaction` |
| Per-tenant rate limiting | Token bucket (`RATE_LIMIT_PER_SEC`, `RATE_LIMIT_BURST`) on both gRPC interceptor and REST middleware | `TestRateLimiterBurstAndRefill` |
| PII redaction | `Redactor` pseudonymises `player_id`, `account_id`, `owner_id`, `external_player_id` and any `<tenant>:player:<id>` substring in **every** outbox payload at the store boundary | `TestRedactorAndAuditLog`, `TestTenantIsolationAndOutboxPIIRedaction` |
| Audit trail | Structured JSON audit entries for settlement, definition publication, campaign creation and grant activation/revocation, with redacted aggregate IDs | `TestRedactorAndAuditLog` |
| Balance integrity | Sorted account locks, post-lock idempotency re-check, double-entry conservation and solvency invariants | `internal/ledger`, `internal/settlement` suites |
| Dependency scanning | `govulncheck@v1.11.0 ./...` in CI (Go 1.26 baseline for patched deps) | `.github/workflows/ci.yml` |

## Configuration

| Env var | Purpose | Default |
|---|---|---|
| `AUTH_HMAC_KEY` | HS256 signing key; **unset enables local demo mode where `X-Tenant-ID` is trusted** | unset (local demo only) |
| `PII_HASH_KEY` | HMAC key for deterministic player pseudonyms | fixed local demo key |
| `RATE_LIMIT_PER_SEC` / `RATE_LIMIT_BURST` | Per-tenant token bucket | 200 / 400 |
| `DATABASE_URL` | PostgreSQL source of truth; also enables reconciliation in `cmd/sink` | unset (memory store in server) |
| `CLICKHOUSE_URL`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` | Analytical store credentials | local container defaults |

## Limitations

- Local demo credentials in `deployments/docker-compose.yml` and `deployments/clickhouse/users.d/boosters.xml` are dev-only; never deploy them to a shared environment.
- `AUTH_HMAC_KEY` must be set outside local development; otherwise the API trusts the tenant header.
- JWTs are verified for HS256 signature and `exp`; key rotation and JWKS are not implemented in this demo.
- Responsible-gambling checks are deterministic rules supplied on the request (`RGContext`), not an external registry lookup.
- ClickHouse projections and NATS JetStream are internal infrastructure; no public network exposure is configured.

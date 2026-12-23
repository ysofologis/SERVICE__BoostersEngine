# web3_boosters — multi-tenant iGaming Promo/Boosters engine (in progress)

R&D experiment for entering the web3/iGaming world: a play-money sandbox for exploring multi-tenant promotional mechanics, exactly-once settlement, event-driven analytics and application security in Go. Synthetic provider simulator only; no Solidity, no real-money endpoint.

Full functional specification and invariant list: `cases/web3_boosters/CASE.md` in the `nanobot-1` workspace.

## Implemented so far

- **Step 0 — bootstrap:** Go module, Dockerfile, Docker Compose (PostgreSQL, NATS with JetStream, ClickHouse, server health endpoint), Makefile.
- **Step 1 — ledger core:** integer minor-unit money (`internal/money`), double-entry validation, invariants I1/I2/I8 checks (`internal/ledger`), transactional outbox envelope (`internal/outbox`), in-memory transactional store for tests (`internal/ledger/memory`), PostgreSQL `FOR UPDATE` store + schema (`internal/ledger/postgres`, `deployments/postgres/001_init.sql`).
- **Step 2 — catalog, campaigns, grants:** versioned immutable definitions (`internal/catalog`), budget-capped campaigns with targeting (`internal/campaign`), idempotent grant activation/revocation/expiry (`internal/grant`), shared domain types (`internal/domain`), unified `WithTx` boundary (`internal/storage`), schema `deployments/postgres/002_catalog.sql`.
- **Step 3 — evaluation engine:** pure deterministic `eval.Evaluate` (`internal/eval`) for the five booster types, integer basis-point math, priority/stacking, eligibility, responsible-gambling pre-checks, cap clamping and SHA-256 decision traces; golden fixtures + 50-run shuffle determinism test.
- **Step 4 — settlement API + outbox relay:** generated gRPC services (`api/proto/boosters/v1`, `gen/boosters/v1`), thin REST JSON adapter (`internal/api`), HMAC tenant authentication, atomic `SettleRound` (`internal/settlement`), `decision_traces` table (`003_settlement.sql`, `004_fix_postings_index.sql`), JetStream outbox relay (`internal/relay`) and synthetic provider simulator (`cmd/simulator`).
- **Step 5 — ClickHouse projections + reconciliation:** HTTP JSONEachRow writer (`internal/sink`), JetStream `BOOSTERS`/`CLICKHOUSE_SINK` consumer, `deployments/clickhouse/001_init.sql` (ReplacingMergeTree tables + `effective_rtp`, `campaign_burn`, `skip_reason_distribution` materialized views), PG-vs-CH drift checker and Prometheus gauges (`internal/reconcile`), `cmd/sink` service on `:8081`.
- **Step 6 — multi-tenancy & security:** HS256 JWT tenant authentication + `X-Tenant-ID` claim match (`internal/security`), tenant context propagation (`internal/tenant`), per-tenant token-bucket rate limiting, structured audit logging, deterministic PII redaction at the outbox boundary, CI dependency scanning (`.github/workflows/ci.yml`), `docs/security.md`. Go baseline raised to 1.26 for patched dependencies.
- **Step 7 — observability, load, chaos and report:** Prometheus settlement metrics + W3C traceparent span logs (`internal/observability`), k6 load/chaos scenarios (`deployments/k6`), automated fault-injection tests (`internal/chaos`), Grafana dashboard JSON, ADRs 0002–0004, architecture diagram, `docs/chaos-report.md` and `docs/EXPERIMENT_REPORT.md`.

## Invariants under test

| ID | Invariant | Test |
|---|---|---|
| I1 | Σ postings = 0 per tenant+currency | `TestPostConservationSolvencyAndOutbox`, `TestPostConcurrentDuplicateDelivery` |
| I2 | No negative balances; bonus cannot cash out | `TestPostInsufficientFundsRollsBackAtomically`, `TestValidateTransactionRejectsInvalidInputs/bonus_cash-out` |
| I3 | Exactly-once settlement under duplicate / concurrent delivery | `TestPostIdempotency`, `TestPostConcurrentDuplicateDelivery` |
| I6 | Tenant isolation | `TestPostCrossTenantAccountRejected` |
| I4 | Grant caps, rounds and expiry | `TestGrantActivationIdempotencyTargetingAndRevocation`, `TestCampaignReserveAndTargeting` |
| I7 | No campaign budget oversell under concurrency | `TestConcurrentGrantActivationDoesNotOversellBudget`, `TestPostgresStep2BudgetContention` |
| I8 | Outbox event committed with postings | `TestPostConservationSolvencyAndOutbox` |

## Quickstart

```sh
make up          # PostgreSQL :5439, NATS :4222/:8222, ClickHouse :8123, server :8080
make test        # go test ./... -race -count=1
# full suite:
DATABASE_URL=... CLICKHOUSE_URL=... NATS_URL=... go test ./... -race -count=1
make build       # go build ./...
go run ./cmd/simulator -tenant demo -player p1 -rounds 5   # emits rounds + duplicate replays
curl localhost:8080/healthz
curl localhost:8080/readyz
# gRPC listens on :9090 (boosters.v1.SettlementService)
# sink exposes Prometheus drift gauges on :8081/metrics
```

## Architecture

```mermaid
flowchart LR
    P[Provider / k6 simulator] -->|gRPC + REST| API[Boosters API]
    API --> TX[(PostgreSQL: accounts, postings, idempotency, outbox)]
    TX -->|outbox relay| N[NATS JetStream]
    N --> SINK[ClickHouse sink] --> CH[(ClickHouse: RTP, uplift, burn)]
    CH --> REC[Reconciliation worker] --> TX
```

Reports: `docs/EXPERIMENT_REPORT.md`, `docs/chaos-report.md`, `docs/architecture.md`.

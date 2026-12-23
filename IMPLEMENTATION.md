# IMPLEMENTATION.md — Implementation Plan

## 1. Current state (baseline commit)

Steps 0 and 1 are complete in `/storage/drive-S/Work/SideProjects/web3_boosters/` and captured in the initial commit on `main`.

**Files present at baseline**

```text
cmd/server/main.go                                health + readiness HTTP server
deployments/Dockerfile                            golang:1.24-alpine build, alpine runtime
deployments/docker-compose.yml                    postgres:17, nats:2.11-alpine (-js), clickhouse:24.8, server
deployments/postgres/001_init.sql                  tenants, accounts, postings, idempotency_keys, outbox_events
docs/adr/0001-double-entry-ledger-and-outbox.md    storage and consistency decision
internal/money/{money.go,money_test.go}            checked int64 minor-unit arithmetic
internal/outbox/event.go                          UUIDv4 event envelope, schema v1
internal/ledger/{ledger.go,service.go,service_test.go}
internal/ledger/memory/store.go                   transactional in-memory store for fast invariant tests
internal/ledger/postgres/{store.go,store_integration_test.go}
Makefile, README.md, PRODUCT.md, SPECS.md, IMPLEMENTATION.md, go.mod, go.sum
```

**Verified baseline commands and results**

| Command | Result |
|---|---|
| `go vet ./...` | clean |
| `gofmt -l .` | empty |
| `go test ./... -race -count=1` | 10 unit test functions pass |
| `DATABASE_URL='postgres://boosters:boosters_dev_only@localhost:5439/boosters?sslmode=disable' go test ./... -race -count=1` | unit + PG integration test pass (concurrent duplicate callbacks on live PostgreSQL) |
| `docker compose -f deployments/docker-compose.yml up -d --wait` | postgres, nats, clickhouse, server all healthy |
| `curl localhost:8080/healthz` / `/readyz` | `{"status":"ok"}` / `{"status":"ready"}` |

Runtime: Go 1.27.5 on host, `go.mod` pinned to `go 1.24`, pgx v5.7.4, `golang.org/x/{sync,text,crypto}` compatible with `golang:1.24-alpine`.

**Defects already found and fixed (do not regress)**
1. Idempotency enforced on both `(tenant_id, key)` and `(tenant_id, transaction_id)`, re-checked after `SELECT ... FOR UPDATE`; accounts locked in sorted ID order to prevent deadlocks.
2. Posting IDs are `tenant_id:transaction_id:seq` because `postings.id` is a global primary key.
3. `go.mod` pinned with `go mod tidy -go=1.24`; newer host toolchains bump the directive and break the container build.
4. Concurrency tests deep-copy shared input slices per goroutine; otherwise `-race` reports fixture races.

## 2. Target architecture

```text
                         gRPC + REST (tenant JWT + Idempotency-Key)
                                        │
                       ┌────────────────▼────────────────┐
                       │  API / tenant context / auth    │
                       └────────────────┬────────────────┘
                                        │
        ┌───────────────────────────────▼───────────────────────────────┐
        │  Settlement transaction (PostgreSQL, single WithTx)          │
        │  idempotency → sorted locks → pure Evaluate → grant/campaign  │
        │  locks → accounts → postings → trace → outbox                 │
        └───────────────────────────────┬───────────────────────────────┘
                                        │ outbox_events
                    ┌───────────────────┴───────────────────┐
                    │ relay (publishes only after commit)   │
                    └───────────────────┬───────────────────┘
                                        ▼
                          NATS JetStream (boosters.v1.<tenant>.*)
                                        │
                                        ▼
                          ClickHouse sink (event_id dedupe)
                                        │
                          reconciliation worker → drift metric
```

## 3. Engineering rules (from `transactional-ledger-services`)

1. Integer minor units, checked `math/big` arithmetic, one currency per transaction, no floats anywhere in settlement paths.
2. Enumerate named, testable invariants first; give each invariant a dedicated test.
3. All balance-derived writes happen inside `WithTx`; never publish to a broker before commit.
4. Enforce idempotency on both caller key and business `transaction_id`; re-check after row locks; lock accounts in sorted ID order.
5. Prefix deterministic IDs with `tenant_id` for any globally PK'd table.
6. Keep the in-memory transactional store for fast invariant tests **and** a `DATABASE_URL`-gated PostgreSQL integration test for lock/constraint behaviour.
7. Align `go.mod` with the Dockerfile Go version using `go mod tidy -go=<version>`; verify with `docker compose up -d --wait` + health endpoints.
8. Deep-copy shared input slices in concurrency tests; run `go test ./... -race -count=1`.
9. Report benchmark numbers only with the exact command, commit, and hardware (metric provenance rule).

## 4. Step-by-step plan

### Step 2 — Catalog, campaigns, and grant state machine

**Deliverables**
- `migrations/002_catalog.sql` (or extend `deployments/postgres/001_init.sql` before first production use): `booster_definitions`, `campaigns`, `booster_grants`, `players` with tenant FKs and CHECK constraints.
- `internal/catalog`: versioned `BoosterDefinition` publish/get/list; immutable published versions.
- `internal/campaign`: targeting rules, budget cap, `DRAFT → ACTIVE → COMPLETED|BUDGET_EXHAUSTED|CANCELED`.
- `internal/grant`: `PENDING → ACTIVE → EXHAUSTED|EXPIRED|CANCELED|REVOKED`, grant/revoke/expire with `Idempotency-Key`, row-level locking on grant and campaign budget.
- Repository interfaces implemented for both memory and PostgreSQL stores.

**Gate:** FR-01, FR-02, FR-03; invariants I4 and I7 under concurrent grant activation and budget contention (`-race` + `DATABASE_URL` integration).

### Step 3 — Deterministic evaluation engine

**Deliverables**
- `internal/eval`: pure `Evaluate(round, grants, catalog) DecisionTrace`, strategies for the five booster types in `SPECS.md §4.1`, stacking exclusion/priority, skip reasons, RG pre-checks, `trace_hash`.
- Golden fixture tests for each booster type and stacking conflict; property-based tests for determinism (I5) and cap adherence (I4).

**Gate:** `go test ./internal/eval/... -race` green, no DB or I/O imports in `internal/eval`.

### Step 4 — Round ingestion and atomic settlement API **(implemented; `6e1a303` + Step 4 commit)**

**Deliverables**
- gRPC service definitions (`api/proto/...`) + generated stubs, or chi REST + gRPC-gateway equivalent; tenant JWT middleware with claim-vs-header verification.
- `internal/settlement`: `SettleRound` orchestrating Step 4.2 of `SPECS.md` in one `ledger.Tx` (shared transaction boundary extended to grants, traces, campaign burn).
- `internal/relay`: outbox publisher to JetStream keyed on `event_id` with crash-recovery replay.
- Synthetic game-provider simulator to emit rounds, duplicates, and out-of-order callbacks.

**Gate (verified):** I3, I4, I7, I8 on memory and live PostgreSQL under concurrent duplicate callbacks; relay publishes with JetStream `MsgId` dedupe (`NATS_URL` gated test); live simulator run verified 5 rounds + 5 duplicate replays with identical trace hashes and 14/14 outbox events published. Kill-between-post-and-relay chaos injection deferred to Step 7.

### Step 5 — JetStream → ClickHouse projections and reconciliation **(implemented)**

**Deliverables**
- `internal/sink`: batched ClickHouse inserts with `event_id` dedupe; `deployments/clickhouse/001_init.sql` tables and materialized views from `SPECS.md §6`.
- `internal/reconcile`: periodic PG-vs-CH aggregate comparison, `reconciliation_snapshots` rows, Prometheus drift metric.

**Gate (verified):** live `demo5` run of 5 rounds + 5 duplicate replays gave `booster_reconciliation_drift_minor{tenant="demo5"} 0`, `count_drift 0`, `effective_rtp` stake=5000/returned=2300 and `campaign_burn` reserved=100000/grants=1; full unit + PG + ClickHouse + NATS suite green under `-race`.

### Step 6 — Multi-tenancy and application security **(implemented)**

**Deliverables**
- Tenant context propagation into every repository query; JWT claim vs `X-Tenant-ID` enforcement; per-tenant rate limiting; audit log; PII redaction in event payloads; dependency scan in CI.

**Gate (verified):** `TestTenantIsolationAndOutboxPIIRedaction`, `TestCrossTenantRPCIsolation`, `TestRESTAuthTenantClaimAndRateLimit`; live run with `AUTH_HMAC_KEY` set returned 403 on tenant-claim mismatch, 0 raw player IDs in PG outbox, pseudonymised `player_id` in ClickHouse, zero drift; `govulncheck@v1.11.0 ./...` reports 0 reachable vulnerabilities after upgrading to Go 1.26 / patched deps.

### Step 7 — Observability, load, chaos, and proof package **(implemented)**

**Deliverables**
- OTel spans across ingest → evaluate → ledger → outbox → sink; Prometheus metrics; Grafana dashboard JSON.
- k6 load scenario against the simulator; chaos/fault-injection report; ADRs; Mermaid architecture diagram; 2–3 page technical writeup mapping each experiment requirement to a file and test.

**Gate:** every published number includes the exact command, commit SHA, and host hardware; no estimated figures.

### Step 8 — Publication and experiment report **(complete)**

**Deliverables:** tag `v0.1.0`, publish a concise experiment report covering what was built, measured and deliberately left out; update `cases/web3_boosters/CASE.md` status to `30-Resolved` with the final outcome.

## 5. Local workflow

```sh
make up                                   # start dependencies + server
make test                                 # go test ./... -race -count=1 (unit-fast)
DATABASE_URL='postgres://boosters:boosters_dev_only@localhost:5439/boosters?sslmode=disable' \
  go test ./... -race -count=1             # full suite incl. PG integration
make vet && make fmt && make build
git status --short                        # keep commits small, one step per commit
```

Do not commit secrets or generated credentials. The compose password is a local dev-only value and must never be reused outside this demo.

## 6. Open decisions

1. **Naming:** local folder `web3_boosters`, public repo `SERVICE__BoostersEngine` (avoids overclaiming on-chain experience; confirmed by the configured `origin`).
2. **Currency precision:** `int64` minor units covers EUR cents and standard 18-decimal token smallest units; high-precision or custom-decimal tokens require a decimal type before Step 1 schemas are extended.
3. **Out-of-order callbacks:** bounded reordering in v1; unbounded late arrivals require reversal postings and new invariants.
4. **Fraud:** deterministic velocity rules only; ML clustering deferred.

# `SERVICE__BoostersEngine` — R&D Experiment Report

**Purpose:** an R&D experiment for entering the web3/iGaming world — exploring the engineering problems of a multi-tenant promotional ("Boosters") backend in a controlled play-money sandbox.

**Measured commit:** `a9d36a2` · **Date:** 2026-12-23 · **Host:** x86_64, 12 vCPU Intel Core i7-8700 @ 3.20GHz, 46 GiB RAM (shared host also running Docker, browser and agent tooling) · **Stack:** Go 1.26, PostgreSQL 17, NATS 2.11 JetStream, ClickHouse 24.8, k6 v0.54.0.

---

## 1. What the experiment set out to learn

iGaming promotion engines sit at an awkward intersection: player-facing money decisions must be exactly right under concurrency and retries, while analytics must keep up with high-volume activity without ever becoming authoritative for balances. The experiment built a single Go service to test concrete answers to five questions:

1. Can booster economics (multipliers, cashback, free spins, points boosts, wager rebates) be expressed as a **pure deterministic evaluation function** with integer-only arithmetic and an auditable decision trace?
2. Can duplicate provider callbacks, crashing processes and broker outages be survived with **exactly-once settlement** and zero balance drift?
3. Can multi-tenant isolation and player-identifier redaction be enforced structurally rather than by convention?
4. Can a columnar store project player activity into useful analytics (effective RTP, campaign burn, skip reasons) while a reconciliation loop detects divergence from PostgreSQL?
5. What does the system actually do under sustained load and a hard process kill?

## 2. Architecture in brief

```mermaid
flowchart LR
    C[REST / gRPC + k6] --> A[api.Server: JWT, rate limit, tenant ctx, audit, metrics]
    A --> S[settlement + catalog/campaign/grant]
    S --> E[pure eval.Evaluate]
    S --> P[(PostgreSQL: postings, grants, traces, outbox)]
    P --> R[relay.Relay]
    R --> J[(NATS JetStream BOOSTERS)]
    J --> K[sink.Service]
    K --> H[(ClickHouse: tables + MVs)]
    P --> REC[reconcile.Service]
    H --> REC
```

The central design move is one `storage.Tx` boundary: account locks (sorted by ID), post-lock idempotency re-checks, pure evaluation on freshly locked grants, balanced postings, decision trace, and the outbox event all commit in a single PostgreSQL transaction. Only after commit does the relay publish to JetStream with `WithMsgID(event_id)`.

Full diagrams and ADRs: `docs/architecture.md`, `docs/adr/0001`–`0004`.

## 3. Invariants and how they are proven

| ID | Invariant | Gate |
|---|---|---|
| I1 | Postings net to zero per tenant and currency | `ledger.CheckConservation`, `TestSettleRoundEndToEnd`, live `SELECT sum(amount_minor) FROM postings` → `0` |
| I2 | No negative balances; BONUS cannot cash out | `CheckSolvency`, DB `CHECK` constraints, `TestPostInsufficientFundsRollsBackAtomically` |
| I3 | Exactly-once settlement per `(tenant, transaction_id)` | Unique keys + post-lock re-check; 32-way and 16-way concurrent duplicate tests on memory and PostgreSQL |
| I4 | Grant caps, rounds and expiry | `BoosterGrant.CheckUsable`, `internal/eval` golden cases |
| I5 | Evaluation is pure and deterministic | 50-shuffle `TestDeterministicAcrossShuffles` |
| I6 | Tenant isolation | `TestCrossTenantRPCIsolation`, `TestTenantIsolationAndOutboxPIIRedaction` |
| I7 | No campaign budget oversell | `FOR UPDATE` + optimistic version check; 24–32-way contention tests on memory and PostgreSQL |
| I8 | Outbox committed with postings | `TestPostgresLedgerPostEndToEnd`, `TestBrokerOutageAndRecovery` |

Full verification command (all packages green under `-race`, `go vet ./...` clean, `gofmt -l .` empty, `govulncheck@v1.11.0 ./...` → 0 reachable vulnerabilities):

```sh
DATABASE_URL='postgres://boosters:boosters_dev_only@localhost:5439/boosters?sslmode=disable' CLICKHOUSE_URL='http://127.0.0.1:8123' NATS_URL='nats://127.0.0.1:4222' go test ./... -race -count=1
```

## 4. Measured load (k6)

Tenant `load` seeded with 1,000,000,000 minor units each for TREASURY, player and HOUSE. Command:

```sh
RUN_ID=b3 BASE_URL=http://127.0.0.1:8080 TENANT=load VUS=8 DURATION=20s   /home/developer/go/bin/k6 run deployments/k6/load.js
```

Each iteration sends a `SettleRound` and then an identical duplicate callback, asserting that the duplicate replays with the same `trace_hash`.

| Metric | Observed |
|---|---|
| HTTP requests | 2369 (118.11/s) |
| Iterations (settle + duplicate replay) | 1183 (58.98/s) |
| Checks | 100.00% (4732/4732) |
| `http_req_failed` | 0.08% (2/2369), transport-layer; settlement counters show 1183 committed + 1183 replayed, 0 domain errors |
| Latency avg / p90 / p95 / max | 67.37 ms / 147.67 ms / 187.29 ms / 3.45 s |
| Outbox after catch-up | 0 pending / 15573 published |
| Reconciliation drift | `drift_minor 0`, `count_drift 0` |

These are single-host container numbers on a shared machine, not optimal capacity figures; they establish that the invariant-preserving path is viable and that the analytical pipeline keeps up.

## 5. Chaos / fault injection

Automated tests (`go test ./internal/chaos -race -count=1 -v`) cover broker outage with recovery and cancellation injected mid-commit; both pass with zero state loss or duplication.

Live `SIGKILL` during paced load (see `docs/chaos-report.md` for exact commands): 62 requests, 5 failed during the 2 s outage window (8.06%), 100% of responses either healthy or expected outage. After restart: 0 pending outbox events of 12023, `drift_minor 0`, `count_drift 0`, 20381 postings with 20381 distinct IDs, `sum(amount_minor) = 0`.

## 6. Security and observability

- HS256 JWT `tenant_id` claim must match `X-Tenant-ID` / gRPC metadata; invalid/mismatched tokens return 401/403. Local demo mode (empty `AUTH_HMAC_KEY`) trusts the header and is documented as dev-only.
- Per-tenant token bucket, structured audit records, and deterministic HMAC pseudonymisation of player identifiers at both outbox store implementations (verified: 0 raw player IDs in PostgreSQL outbox, pseudonymised `player_id` in ClickHouse).
- Prometheus settlement counters and latency histograms are served at `:8080/metrics`; reconciliation drift gauges at `:8081/metrics`; W3C `traceparent` propagation produces correlated structured span logs. A Grafana dashboard JSON is provided at `deployments/grafana/boosters-dashboard.json`.
- Dependency baseline raised to Go 1.26 to clear 12 reachable `govulncheck` advisories; current scan reports 0.

## 7. Deliberate exclusions and limitations

- **No Solidity, no chain RPC, no wallet custody.** The "Web3" dimension is explored through token- or fiat-agnostic integer balances, wallet-class separation, and an event schema ready for future on-chain deposit ingestion.
- **No game math or RNG.** Rounds come from a synthetic provider simulator.
- **Play-money only**, no real-money endpoint, no KYC/AML vendor integration, no ML fraud scoring.
- **Out-of-order callbacks:** duplicates and bounded reordering are handled; unbounded late arrivals require reversal postings (new posting type + invariants).
- **Operational scope:** single-host Docker Compose; no Kubernetes manifests, multi-region replication, or key rotation/JWKS. Latency under load reflects a shared development host.

## 8. Next R&D directions

1. Add an on-chain deposit adapter and escrow vault to turn the experiment into a full settlement core.
2. Introduce reversal postings for arbitrarily late provider corrections and property-test the extended invariants.
3. Replace in-process token-bucket limits with a distributed limiter and add JWT key rotation.
4. Instrument OpenTelemetry SDK exporters (Jaeger/Tempo) and run distributed-trace analysis under chaos.
5. Repeat the k6 benchmark on dedicated hardware and record throughput/latency curves against VU count.

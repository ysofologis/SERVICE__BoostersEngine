# Architecture

## Component topology

```mermaid
flowchart TB
    Client[REST / gRPC client + k6] -->|X-Tenant-ID + HS256 JWT| API[api.Server: auth, rate limit, tenant ctx, audit, metrics]
    API --> SET[settlement.Service]
    API --> CAT[catalog.Service]
    API --> CAM[campaign.Service]
    API --> GRT[grant.Service]
    SET --> EVAL[pure eval.Evaluate]
    CAT & CAM & GRT & SET --> TX[(storage.Tx: PostgreSQL)]
    TX --> OB[(outbox_events)]
    OB --> RELAY[relay.Relay: publishes after commit]
    RELAY -->|boosters.v1.tenant.event, MsgID=event_id| JS[(NATS JetStream BOOSTERS)]
    JS --> SINK[sink.Service: CLICKHOUSE_SINK durable]
    SINK --> CH[(ClickHouse: ReplacingMergeTree + MVs)]
    PG[(PostgreSQL: postings, grants, decision_traces)] --> REC[reconcile.Service]
    CH --> REC
    REC -->|/metrics drift gauges| PROM[Prometheus / Grafana]
    API -->|/metrics settle counters + span logs| PROM
```

## Settlement transaction sequence

```mermaid
sequenceDiagram
    participant P as Provider / k6
    participant A as api.Server
    participant S as settlement.Service
    participant DB as PostgreSQL (one Tx)
    participant E as eval.Evaluate (pure)
    P->>A: SettleRound (tenant, round, idempotency key)
    A->>A: verify JWT claim == X-Tenant-ID, rate limit, tenant ctx
    A->>S: SettleRound(Input)
    S->>DB: BEGIN; fast-path idempotency check
    S->>DB: SELECT FOR UPDATE accounts (sorted IDs)
    S->>DB: re-check idempotency after row locks
    S->>DB: lock player grants (sorted IDs)
    S->>E: Evaluate(round, locked grants, catalog, RG)
    E-->>S: DecisionTrace (applied, skipped, trace_hash)
    S->>DB: update grants, balances, postings, decision_traces, outbox, idempotency
    S->>DB: COMMIT (or ROLLBACK on any error)
    S-->>A: Result (committed/replayed)
    A->>A: audit record + metrics + span log
    A-->>P: trace_hash, adjustments
```

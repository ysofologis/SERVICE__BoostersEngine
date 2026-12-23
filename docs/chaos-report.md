# Chaos / fault-injection report

**Commit:** `a9d36a2` · **Date:** 2026-12-23 · **Host:** x86_64, 12 vCPU Intel Core i7-8700 @ 3.20GHz, 46 GiB RAM · **Stack:** Docker Compose (PostgreSQL 17, NATS 2.11 JetStream, ClickHouse 24.8, server, sink)

All measurements below were produced by the exact commands shown; no figures are estimated.

## 1. Automated fault injection (`go test -race`)

Command:

```sh
DATABASE_URL='postgres://boosters:boosters_dev_only@localhost:5439/boosters?sslmode=disable' CLICKHOUSE_URL='http://127.0.0.1:8123' NATS_URL='nats://127.0.0.1:4222' go test ./internal/chaos -race -count=1 -v
```

Result: `PASS` (2 tests).

- `TestBrokerOutageAndRecovery`: 3 settled rounds committed while the publisher injected an outage; `RunOnce` failed with `injected broker outage`, 0 events published, all 6 `round.settled`/`decision.trace` events remained in the outbox. After restoring the publisher, `RunOnce` published all pending events and a second call published 0. Conservation (I1) and solvency (I2) held.
- `TestCancelledCommitRollsBackAtomically`: injected `context.Canceled` at `InsertPostings` after account updates; 0 postings, 0 outbox events added, no decision trace written, grants untouched.

## 2. Live `SIGKILL` during paced load

Setup: tenant `load` seeded in PostgreSQL with 1,000,000,000 minor units each for TREASURY, player and HOUSE.

Commands:

```sh
# background process
RUN_ID=chaos3 BASE_URL=http://127.0.0.1:8080 TENANT=load DURATION=10s   /home/developer/go/bin/k6 run deployments/k6/chaos.js > /tmp/k6_chaos3.log 2>&1

# after 3 seconds
docker compose -f deployments/docker-compose.yml kill -s SIGKILL server
sleep 2
docker compose -f deployments/docker-compose.yml up -d --wait server
```

Observed (`grep -E '✓|✗|http_req_failed|http_reqs|iterations|checks' /tmp/k6_chaos3.log`):

| Metric | Value |
|---|---|
| Requests | 62 (1 VU, paced ~0.15 s) |
| Failed during the 2 s outage | 5 (8.06%) |
| Check `healthy or outage response` | 100% (62/62) |

Recovery checks after restart:

| Check | Command / source | Observed |
|---|---|---|
| Outbox published | `SELECT count(*) FILTER (WHERE published_at IS NULL), count(*) FROM outbox_events WHERE tenant_id='load'` | `0` pending / `12023` total |
| Drift | `curl -sS http://127.0.0.1:8081/metrics \| grep 'tenant="load"'` | `drift_minor 0`, `count_drift 0` |
| Posting uniqueness | `SELECT count(*), count(DISTINCT id) FROM postings` | `20381` rows / `20381` distinct IDs |
| Conservation (I1) | `SELECT sum(amount_minor) FROM postings` | `0` (EUR) |

## 3. Interpretation and limits

- A hard kill in the window between PostgreSQL commit and relay publish leaves `outbox_events` rows committed. On restart, the relay drains them with `jetstream.WithMsgID(event.EventID)`, so JetStream deduplicates any republish.
- Pending outbox events and ClickHouse drift are the observable recovery signals; both returned to zero without manual repair.
- An unpaced chaos attempt (`VUS=4`, no sleep) produced 12,129 requests with 10,177 failures during the same 2 s kill window and the same zero-drift/zero-duplicate recovery; the failure volume is an expected symptom of a hard outage under saturating traffic, not state corruption.
- Not yet injected: network partitions between PostgreSQL and ClickHouse, or disk-full on the broker. These remain open R&D extensions.
